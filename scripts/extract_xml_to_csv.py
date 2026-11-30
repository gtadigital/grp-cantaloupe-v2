"""
Script to extract identifiers and image download URLs from XML files and save the results to a CSV file.

This script parses XML files in a specified input directory, looks for the `_system_object_id` and associated 
download URL of image files marked as "original", and writes the extracted data into a CSV file 
named `id_url_table.csv` in the specified output directory.

Note:
    - The XML files may or may not declare consistent namespaces. This script uses a wildcard namespace selector.
    - The first image file (and the first pdf) of an object is used. The URL is the `deep_link_url` that fylr lists
      for its 'original' version; for pdfs the image is the 'preview' version of the pdf.
    - fylr only lists the file versions if the export asks for them (eas_fields in utils/easydb.py).
      The links need a bearer token (see download_assets_grp.py).

Usage:
    python extract_system_object_ids_and_urls.py /path/to/input_dir /path/to/output_dir

Arguments:
    - input_dir: Directory containing input XML files.
    - output_dir: Directory where the resulting CSV file will be saved.

CSV Output:
The script generates a CSV file with the following columns:
    - _system_object_id: Unique identifier extracted from each XML file
    - image_url: URL of the downloadable image
    - filename: The original XML filename (useful for traceability)
"""


import os
import csv
import xml.etree.ElementTree as ET
import argparse
from utils.logger_helper import setup_logger

logger = setup_logger()

# Define the namespace
# namespace is not defined consistently in all the files
NAMESPACE = {'ns': '*'}


ACCEPTED_IMAGE_EXTS = ('png', 'jpg', 'jpeg', 'tif', 'bmp', 'gif', 'heic')
FILES_XPATH = ".//ns:do_grpm_06/ns:do_digitalobject/ns:files/ns:file"


def find_file(files, file_class, extensions):
    """Return the first <file> of the given class whose extension is accepted."""
    for file_elem in files:
        class_elem = file_elem.find("ns:class", NAMESPACE)
        extension_elem = file_elem.find("ns:extension", NAMESPACE)
        if (class_elem is not None and class_elem.text.strip() == file_class
                and extension_elem is not None and extension_elem.text.strip().lower() in extensions):
            return file_elem
    return None


def get_download_url_from_versions(file_elem, version_name):
    """
    Return the deep link fylr lists for a version ('original' or 'preview') of a file, or None.
    fylr no longer serves the old /eas/partitions download_url.
    """
    if file_elem is None:
        return None
    for version in file_elem.findall("ns:versions/ns:version", NAMESPACE):
        deep_link_elem = version.find("ns:deep_link_url", NAMESPACE)
        if version.get("name") == version_name and deep_link_elem is not None and deep_link_elem.text.strip():
            return deep_link_elem.text.strip()
    return None


# Fallback in case fylr stops listing the versions: the link can be built from the object's _uuid and the file's
# eas-id.
# FYLR_URL = 'https://collections.gta.arch.ethz.ch'
#
# def build_deep_link(object_uuid, file_elem, preview=False):
#     eas_id = file_elem.find("ns:eas-id", NAMESPACE)
#     url = f"{FYLR_URL}/api/v1/objects/uuid/{object_uuid}/file/id/{eas_id.text.strip()}"
#     return url + "/file_version/name/preview" if preview else url


def extract_data_from_xml(xml_file):
    """Extract _system_object_id and download_url from an XML file."""
    try:
        tree = ET.parse(xml_file)
        root = tree.getroot()

        # Extract _system_object_id
        _system_object_id = root.find(".//ns:do_grpm_06/ns:_system_object_id", NAMESPACE)
        if _system_object_id is None:
            logger.warning("!! There's no _system_object_id", xml_file)
            return None

        _system_object_id = _system_object_id.text.strip()

        files = root.findall(FILES_XPATH, NAMESPACE)
        image_file = find_file(files, "image", ACCEPTED_IMAGE_EXTS)
        pdf_file = find_file(files, "office", ("pdf",))

        download_url = get_download_url_from_versions(image_file, "original")
        download_office_url = get_download_url_from_versions(pdf_file, "original")

        # Check for pdfs: the image is then the preview of the pdf
        if download_office_url is not None:
            download_url = get_download_url_from_versions(pdf_file, "preview")

        # Fallback (see build_deep_link above):
        # object_uuid = root.find(".//ns:do_grpm_06/ns:_uuid", NAMESPACE).text.strip()
        # download_url = download_url or build_deep_link(object_uuid, image_file)

        if not download_url:
            logger.debug(f"!! No valid image download_url found in {xml_file}")
            for file_elem in files:
                class_elem = file_elem.find("ns:class", NAMESPACE)
                if class_elem is not None:
                    logger.debug(f"!! file type: {class_elem.text.strip()}")
            return None
        
        # Takes the element after the last slash
        filename = xml_file.rsplit('/', 1)[-1]

        return _system_object_id, filename, download_url, download_office_url

    except Exception as e:
        logger.error(f"Error processing {xml_file}: {e}")
        return None


def process_directory(input_dir, output_dir):
    """Process all XML files in the directory and save results to CSV."""
    filename = "id_url_table.csv"
    output_csv = os.path.join(output_dir, filename)
    with open(output_csv, mode="w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["_system_object_id", "filename", "image_url", "pdf_url"])  # Write header

        for filename in os.listdir(input_dir):
            if filename.endswith(".xml"):
                file_path = os.path.join(input_dir, filename)
                # Process XML file
                extracted_data = extract_data_from_xml(file_path)

                if extracted_data:
                    writer.writerow(extracted_data)

    logger.info(f"CSV file saved: {output_csv}")


if __name__ == "__main__":
    # Argument parser
    parser = argparse.ArgumentParser(description="Extract system_object_id and download_url from XML files and save to CSV.")
    parser.add_argument("input_dir", help="Directory containing XML files")
    parser.add_argument("output_dir", help="Output CSV directory")

    args = parser.parse_args()

    process_directory(args.input_dir, args.output_dir)
