"This lambda function is triggered by an S3 event when a FLAG file is uploaded to the bucket. It performs the following steps:"
"1. Reads the S3 event to get the bucket name and object key."
"2. Validates that the bucket name matches the expected bucket."
"3. Validates that the uploaded file is a FLAG file (API.flg)."
"4. Reads the source configuration from S3."
"5. Finds the configuration for the 'API' source."
"6. Validates that the uploaded FLAG file matches the configured trigger file."
"7. Calculates the business date (BD-1) based on the current date."
"8. Archives the uploaded FLAG file to the configured archive folder."
"9. Finds the configuration for the business day (BD-1) and retrieves the expected"
" file count and configured files."
"10. Builds the L0 folder prefix based on the business date."
"11. Lists the received data files in the L0 folder."
"12. Validates that the number of received data files matches the expected count."
"13. Validates each received data file against the configured files.    "
"14. If any validation fails, moves all received data files to the ERROR folder."
"15. If all validations pass, checks the archive for duplicate data files and moves any duplicates to the REJECT folder."
"16. Invokes the child lambda function for each valid data file to process it."
"17. Returns a response indicating the status of the parent lambda execution, including counts of expected, received, valid, invalid, duplicate files, and the number of child lambda invocations."



"mahammd is developer"

import boto3
import json
import os
import logging
import urllib.parse

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo


# ============================================================
# AWS CLIENTS
# ============================================================

s3_client = boto3.client("s3")
lambda_client = boto3.client("lambda")


# ============================================================
# LOGGER
# ============================================================

logger = logging.getLogger()
logger.setLevel(logging.INFO)


# ============================================================
# ENVIRONMENT VARIABLES
# ============================================================

BUCKET_NAME = os.environ["BUCKET_NAME"]

CONFIG_KEY = os.environ["CONFIG_KEY"]

CHILD_LAMBDA_NAME = os.environ["CHILD_LAMBDA_NAME"]


# ============================================================
# CONSTANTS
# ============================================================

SOURCE_FILE_EXTENSION = ".txt.gz.pgp"


# ============================================================
# LAMBDA HANDLER
# ============================================================

def lambda_handler(event, context):

    logger.info("Parent Lambda started")
    print(event)

    try:

        # ----------------------------------------------------
        # 1. Read S3 event
        # ----------------------------------------------------

        record = event["Records"][0]

        bucket_name = record["s3"]["bucket"]["name"]

        source_key = urllib.parse.unquote_plus(
            record["s3"]["object"]["key"]
        )

        logger.info(
            "Triggered bucket: %s",
            bucket_name
        )

        logger.info(
            "Triggered key: %s",
            source_key
        )


        # ----------------------------------------------------
        # 2. Validate bucket
        # ----------------------------------------------------

        if bucket_name != BUCKET_NAME:

            raise ValueError(
                f"Unexpected bucket: {bucket_name}"
            )


        # ----------------------------------------------------
        # 3. Validate trigger file
        # ----------------------------------------------------

        file_name = source_key.split("/")[-1]

        if file_name != "API.flg":

            logger.info(
                "Ignoring non-trigger file: %s",
                file_name
            )

            return {
                "statusCode": 200,
                "message": "Not a trigger file"
            }


        # ----------------------------------------------------
        # 4. Read source configuration from S3
        # ----------------------------------------------------

        config = read_source_config()

        logger.info(
            "Source configuration loaded successfully"
        )


        # ----------------------------------------------------
        # 5. Find API configuration
        # ----------------------------------------------------

        source_config = get_source_config(
            config,
            "API"
        )

        logger.info(
            "Source configuration found for API"
        )


        # ----------------------------------------------------
        # 6. Validate trigger file name
        # ----------------------------------------------------

        configured_trigger = source_config["fileTrigger"]

        if file_name != configured_trigger:

            raise ValueError(
                f"Invalid trigger file. "
                f"Expected {configured_trigger}, "
                f"received {file_name}"
            )


        # ----------------------------------------------------
        # 7. Calculate BD-1
        # ----------------------------------------------------
        #
        # Example:
        #
        # Current date = 2026-11-15
        #
        # BD-1 = 2026-11-14
        #
        # ----------------------------------------------------

        business_date = get_business_date("BD-1")

        logger.info(
            "BD-1 business date: %s",
            business_date
        )


        # ----------------------------------------------------
        # 8. Archive trigger FLAG file
        # ----------------------------------------------------
        #
        # API.flg is only the trigger.
        #
        # It is NOT part of data-file validation.
        #
        # ----------------------------------------------------

        move_file(
            BUCKET_NAME,
            source_key,
            source_config["archiveFolder"],
            business_date
        )

        logger.info(
            "Trigger file archived successfully: %s",
            source_key
        )


        # ----------------------------------------------------
        # 9. Find BD-1 configuration
        # ----------------------------------------------------

        business_day_config = get_business_day_config(
            source_config,
            "BD-1"
        )

        expected_file_count = business_day_config[
            "expectedFileCount"
        ]

        configured_files = business_day_config[
            "files"
        ]

        logger.info(
            "Expected data file count: %s",
            expected_file_count
        )

        logger.info(
            "Configured data files: %s",
            configured_files
        )


        # ----------------------------------------------------
        # 10. Build L0 folder
        # ----------------------------------------------------

        l0_prefix = (
            f"DEV/L0-STAGING/"
            f"API/"
            f"{business_date}/"
        )

        logger.info(
            "L0 prefix: %s",
            l0_prefix
        )


        # ----------------------------------------------------
        # 11. List ONLY data files
        # ----------------------------------------------------
        #
        # API.flg will NOT be returned because
        # list_data_files() only picks .txt.gz.pgp files.
        #
        # ----------------------------------------------------

        received_files = list_data_files(
            BUCKET_NAME,
            l0_prefix
        )

        logger.info(
            "Received data file count: %s",
            len(received_files)
        )

        logger.info(
            "Received data files: %s",
            received_files
        )


        # ----------------------------------------------------
        # 12. Validate expected DATA file count
        # ----------------------------------------------------

        file_count_error = None

        if len(received_files) != expected_file_count:

            file_count_error = (
                f"File count validation failed. "
                f"Expected {expected_file_count}, "
                f"received {len(received_files)}"
            )

            logger.error(
                file_count_error
            )


        # ----------------------------------------------------
        # 13. Validate received DATA files
        # ----------------------------------------------------

        validation_result = validate_received_files(
            received_files,
            configured_files,
            business_date
        )

        invalid_files = validation_result[
            "invalid_files"
        ]

        valid_files = validation_result[
            "valid_files"
        ]

        missing_files = validation_result[
            "missing_files"
        ]


        # ----------------------------------------------------
        # 14. Move files to ERROR if validation failed
        # ----------------------------------------------------

        if (
            file_count_error
            or invalid_files
            or missing_files
        ):

            logger.error(
                "File validation failed."
            )

            logger.error(
                "Moving all received data files "
                "to ERROR folder."
            )


            # ------------------------------------------------
            # Move ALL received files to ERROR
            # ------------------------------------------------

            for received_file in received_files:

                logger.error(
                    "Moving file to ERROR: %s",
                    received_file
                )

                move_file(
                    BUCKET_NAME,
                    received_file,
                    source_config["errorFolder"],
                    business_date
                )


            # ------------------------------------------------
            # Return validation failure
            # ------------------------------------------------

            return {
                "statusCode": 400,
                "message": "File validation failed",
                "businessDate": business_date,
                "expectedFileCount": expected_file_count,
                "receivedFileCount": len(received_files),
                "invalidFiles": invalid_files,
                "missingFiles": missing_files
            }


        # ----------------------------------------------------
        # 15. All file validations passed
        # ----------------------------------------------------

        logger.info(
            "All file validations passed successfully"
        )


        # ----------------------------------------------------
        # 16. Check Archive for duplicate DATA files
        # ----------------------------------------------------

        files_to_process = []

        duplicate_files = []

        for file_info in valid_files:

            file_key = file_info["key"]

            file_name = file_key.split("/")[-1]

            archive_key = (
                source_config["archiveFolder"]
                + business_date
                + "/"
                + file_name
            )


            if object_exists(
                BUCKET_NAME,
                archive_key
            ):

                logger.warning(
                    "Duplicate file found: %s",
                    file_name
                )

                duplicate_files.append(
                    file_key
                )


                move_file(
                    BUCKET_NAME,
                    file_key,
                    source_config["rejectFolder"],
                    business_date
                )


            else:

                files_to_process.append(
                    file_info
                )


        # ----------------------------------------------------
        # 17. Invoke Child Lambda
        # ----------------------------------------------------

        invoked_count = 0

        for file_info in files_to_process:

            payload = {

                "bucket": BUCKET_NAME,

                "sourceKey":
                    file_info["key"],

                "sourceName":
                    "API",

                "businessDay":
                    "BD-1",

                "businessDate":
                    business_date,

                "fileName":
                    file_info["fileName"],

                "targetTable":
                    file_info["targetTable"],

                "partition":
                    file_info["partition"],

                "validation":
                    file_info["validation"]
            }


            logger.info(
                "Invoking Child Lambda for %s",
                file_info["fileName"]
            )


            lambda_client.invoke(

                FunctionName=CHILD_LAMBDA_NAME,

                InvocationType="Event",

                Payload=json.dumps(
                    payload
                ).encode("utf-8")
            )


            invoked_count += 1


        # ----------------------------------------------------
        # 18. Final response
        # ----------------------------------------------------

        logger.info(
            "Parent Lambda completed successfully"
        )

        return {

            "statusCode": 200,

            "message":
                "Parent Lambda completed successfully",

            "businessDate":
                business_date,

            "expectedFileCount":
                expected_file_count,

            "receivedFileCount":
                len(received_files),

            "validFileCount":
                len(valid_files),

            "invalidFileCount":
                len(invalid_files),

            "duplicateFileCount":
                len(duplicate_files),

            "childLambdaInvoked":
                invoked_count,

            "missingFiles":
                missing_files
        }


    except Exception as e:

        logger.exception(
            "Parent Lambda failed"
        )

        return {

            "statusCode": 500,

            "message":
                "Parent Lambda failed",

            "error":
                str(e)
        }


# ============================================================
# READ SOURCE CONFIGURATION
# ============================================================

def read_source_config():

    response = s3_client.get_object(

        Bucket=BUCKET_NAME,

        Key=CONFIG_KEY
    )


    config_content = response[
        "Body"
    ].read().decode("utf-8")


    return json.loads(
        config_content
    )


# ============================================================
# GET SOURCE CONFIG
# ============================================================

def get_source_config(
    config,
    source_name
):

    for source in config["sources"]:

        if source["sourceName"] == source_name:

            return source


    raise ValueError(
        f"Source configuration not found: "
        f"{source_name}"
    )


# ============================================================
# GET BUSINESS DAY CONFIG
# ============================================================

def get_business_day_config(
    source_config,
    business_day
):

    for bd_config in source_config[
        "businessDays"
    ]:

        if bd_config[
            "businessDay"
        ] == business_day:

            return bd_config


    raise ValueError(
        f"Business day configuration "
        f"not found: {business_day}"
    )


# ============================================================
# GET BUSINESS DATE
# ============================================================

def get_business_date(
    business_day
):

    """
    BD-1 means previous calendar day.

    Example:

    Current date:
        2026-11-15

    BD-1:
        2026-11-14
    """

    if business_day == "BD-1":

        india_time = datetime.now(
            ZoneInfo("Asia/Kolkata")
        )

        business_date = (
            india_time.date()
            - timedelta(days=1)
        )

        return business_date.strftime(
            "%Y-%m-%d"
        )


    raise ValueError(
        f"Unsupported business day: "
        f"{business_day}"
    )


# ============================================================
# LIST DATA FILES
# ============================================================

def list_data_files(
    bucket,
    prefix
):

    """
    List ONLY data files.

    API.flg is automatically ignored
    because it does not end with
    .txt.gz.pgp.
    """

    response = s3_client.list_objects_v2(

        Bucket=bucket,

        Prefix=prefix
    )


    data_files = []


    for obj in response.get(
        "Contents",
        []
    ):

        key = obj["Key"]


        if key.endswith(
            SOURCE_FILE_EXTENSION
        ):

            data_files.append(key)


    return data_files


# ============================================================
# VALIDATE RECEIVED DATA FILES
# ============================================================

def validate_received_files(
    received_files,
    configured_files,
    business_date
):

    valid_files = []

    invalid_files = []

    configured_file_names = set()

    received_file_names = set()


    # --------------------------------------------------------
    # Build configured file name set
    # --------------------------------------------------------

    for config in configured_files:

        configured_file_names.add(
            config["fileName"]
        )


    # --------------------------------------------------------
    # Validate each received DATA file
    # --------------------------------------------------------

    for file_key in received_files:

        actual_file_name = (
            file_key
            .split("/")[-1]
        )


        # ----------------------------------------------------
        # Validate source and date in filename
        # ----------------------------------------------------
        #
        # Expected:
        #
        # API_2026-11-14_employee.txt.gz.pgp
        #
        # ----------------------------------------------------

        expected_prefix = (
            "API_"
            + business_date
            + "_"
        )


        if not actual_file_name.startswith(
            expected_prefix
        ):

            logger.error(
                "Invalid date/source in filename: %s",
                actual_file_name
            )

            invalid_files.append(
                file_key
            )

            continue


        # ----------------------------------------------------
        # Extract logical file name
        # ----------------------------------------------------

        logical_file_name = (
            actual_file_name
            .replace(
                expected_prefix,
                "",
                1
            )
        )


        logical_file_name = (
            logical_file_name
            .replace(
                ".txt.gz.pgp",
                "",
                1
            )
        )


        received_file_names.add(
            logical_file_name
        )


        # ----------------------------------------------------
        # Find matching configuration
        # ----------------------------------------------------

        matched_config = None


        for config in configured_files:

            if config[
                "fileName"
            ] == logical_file_name:

                matched_config = config

                break


        # ----------------------------------------------------
        # No configuration found
        # ----------------------------------------------------

        if matched_config is None:

            logger.error(
                "File not configured: %s",
                actual_file_name
            )

            invalid_files.append(
                file_key
            )

            continue


        # ----------------------------------------------------
        # Valid data file
        # ----------------------------------------------------

        valid_files.append({

            "key":
                file_key,

            "fileName":
                matched_config["fileName"],

            "partition":
                matched_config["partition"],

            "targetTable":
                matched_config["targetTable"],

            "validation":
                matched_config["validation"]
        })


    # --------------------------------------------------------
    # Find missing configured files
    # --------------------------------------------------------

    missing_files = (
        configured_file_names
        - received_file_names
    )


    return {

        "valid_files":
            valid_files,

        "invalid_files":
            invalid_files,

        "missing_files":
            list(missing_files)
    }


# ============================================================
# CHECK S3 OBJECT
# ============================================================

def object_exists(
    bucket,
    key
):

    try:

        s3_client.head_object(

            Bucket=bucket,

            Key=key
        )

        return True


    except s3_client.exceptions.ClientError as e:

        error_code = e.response[
            "Error"
        ]["Code"]


        if error_code in [
            "404",
            "NoSuchKey"
        ]:

            return False


        raise


# ============================================================
# MOVE FILE
# ============================================================

def move_file(
    bucket,
    source_key,
    destination_folder,
    business_date
):

    file_name = (
        source_key
        .split("/")[-1]
    )


    destination_key = (
        destination_folder
        + business_date
        + "/"
        + file_name
    )


    logger.info(
        "Moving file from %s to %s",
        source_key,
        destination_key
    )


    # --------------------------------------------------------
    # Copy
    # --------------------------------------------------------

    s3_client.copy_object(

        Bucket=bucket,

        CopySource={
            "Bucket": bucket,
            "Key": source_key
        },

        Key=destination_key
    )


    # --------------------------------------------------------
    # Delete original
    # --------------------------------------------------------

    s3_client.delete_object(

        Bucket=bucket,

        Key=source_key
    )


    logger.info(
        "File moved successfully: %s",
        destination_key
    )