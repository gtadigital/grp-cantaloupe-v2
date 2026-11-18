"""
Download and format XML data from an EasyDB GTA instance.

This script authenticates with the EasyDB system, downloads item data from a specific module 
(e.g., 'person', 'group'), saves the data as XML files, and formats the files by cleaning 
unwanted attributes. It also updates metadata for future sync operations.

Usage:
    python download_data_from_easydb.py --login <login> --password <password> \
        --module <module_name> --outputFolder <folder> [--filenamePrefix <prefix>] [--downloadWhat <type>]

Arguments:
    --login           (str)  : EasyDB login email (required)
    --password        (str)  : EasyDB account password (required)
    --module          (str)  : Name of the module to download (e.g., "person", "group") (required)
    --outputFolder     (str)  : Root folder where XML files will be saved (required)
    --filenamePrefix  (str)  : Prefix for generated XML files (optional, default: "item-")
    --downloadWhat    (str)  : Download mode ("all", "update", or "sample"; optional, default: "update")

Download Modes:
    - "all"     : Downloads all items, ignoring last sync time.
    - "update"  : Downloads only updated items since the last recorded sync (default).
    - "sample"  : Downloads a small subset of sample data for testing purposes.

Example:
    python download_data_from_easydb.py \
        --login user@example.com \
        --password secret123 \
        --module person \
        --outputFolder ./data/ \
        --filenamePrefix person- \
        --downloadWhat all
"""

import argparse
import os
import sys
import pathlib
import pytz
from datetime import datetime, timezone
# from tqdm import tqdm
import re

sys.path.append( 'utils' )
from easydb import Session, start_session, authenticate_session, deauthenticate_session, run_export_pipeline, check_for_updates
from lib.Metadata import ItemMetadata
from utils.logger_helper import setup_logger
logger = setup_logger()

# fylr instance (OAuth2 login; the easydb 5 /api/v1/session flow no longer exists)
EASYDB_URL = 'https://collections.gta.arch.ethz.ch'

def sanitize_path(path):
    """
    Ensures that a given file path ends with a forward slash ('/').
    """
    if path[-1] != '/':
        return path + '/'
    return path

def format_file(xml):
    """
    Formats an XML file by removing attributes from the <objects> tag.
    """
    with open(xml, "r", encoding="utf-8") as file:
        xml_content = file.read()

    # Remove attributes from the <objects> tag, leaving just <objects>
    xml_content = re.sub(r'<objects\b[^>]*>', '<objects>', xml_content)

    with open(xml, "w", encoding="utf-8") as file:
        file.write(xml_content)

def format_all_files(path):
    """
    Formats all XML files in a given directory and its subdirectories.
    Output: Formats `file1.xml`, `file2.xml`, and `file3.xml`.
    """
    paths = []
    for subpath in pathlib.Path(path).rglob("*"):
        if str(subpath)[-3:] == 'xml':
            format_file(str(subpath))
        if subpath.is_dir():
            if subpath.parent in paths:
                paths.remove(subpath.parent)
            paths.append(subpath)

def main(*, login, password, client_id, objecttype, outputFolder, filenamePrefix='item-', downloadWhat='update'):
    """
    Main function to handle authentication, downloading, formatting, and metadata updates.
    """
    download_path = sanitize_path(outputFolder)

    ezdb = Session(EASYDB_URL, client_id=client_id)
    start_session(ezdb)
    ezdb._setLogin(login)
    ezdb._setPassword(password)
    authenticate_session(ezdb)

    try:
        metadata = ItemMetadata(outputFolder)

        # READ DATE FROM THE METADATA FILE
        try:
            lastUpdated = metadata.getLastUpdatedDate()
        except Exception:
            lastUpdated = None

        # Set `lastUpdated` to '1970-01-01 00:00:00.000' if downloadWhat is "all" or if lastUpdated does not exist yet
        if downloadWhat == "all" or lastUpdated is None:
            lastUpdated = '1970-01-01T00:00:00Z'
        logger.info(f'Last update module: {lastUpdated}')

        there_are_updates = check_for_updates(ezdb, objecttype, lastUpdated)
        if not there_are_updates:
            logger.info("No updates found since last download. Exiting.")
            return

        run_export_pipeline(ezdb, objecttype, download_path, metadata, filenamePrefix)
    finally:
        # always revoke the token, also when there are no updates or an error occurs
        deauthenticate_session(ezdb)

    # Format all XML files in the download directory
    format_all_files(download_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description = 'Download XML data from fylr (formerly EasyDB)')
    parser.add_argument('--login', required=True, help='login for the fylr portal')
    parser.add_argument('--password', required=False, default=None, help='password for the fylr portal (prefer the FYLR_PASSWORD environment variable)')
    parser.add_argument('--clientId', required=False, default=None, help='OAuth2 client id of the fylr instance (or FYLR_CLIENT_ID environment variable)')
    parser.add_argument('--module',required=True, help='name of the module to download items from')
    parser.add_argument('--outputFolder',required=True, help='base folder')
    parser.add_argument('--filenamePrefix', required= False, help='Prefix to use for the filenames of the XML files. Defaults to "item-"')
    parser.add_argument('--downloadWhat', required=False, default=None, help='Which data to download ("all", "update", or "sample")')

    args = parser.parse_args()
    password = args.password or os.environ.get('FYLR_PASSWORD')
    client_id = args.clientId or os.environ.get('FYLR_CLIENT_ID')
    if not password:
        parser.error('password missing: use --password or the FYLR_PASSWORD environment variable')
    if not client_id:
        parser.error('OAuth2 client id missing: use --clientId or the FYLR_CLIENT_ID environment variable')

    main(login=args.login, password=password, client_id=client_id, objecttype=args.module, outputFolder=args.outputFolder,
         filenamePrefix=args.filenamePrefix or 'item-', downloadWhat=args.downloadWhat or "update")
