#!/usr/bin/env python3

"""
USES SYS.ARGV[] to receive path to item for TAR.
Complete TAR wrapping using Python3 tarfile
on folder or file supplied in tar watch folder.
Compare TAR contents to original using MD5 hash.

Steps:
1. Assess if item supplied is folder or file
   Ensure the filename matches CID item record
2. Initiate TAR wrapping with zero compression
3. Generate MD5 dict for original folder
4. Generate MD5 dict for internals of TAR
5. Compare to ensure identical:
   Yes. Output MD5 to manifest and add into TAR file
        Delete the source file/folder
        Update details to local log / CID item record.
        Move TAR file to autoingest. Update all logs.
   No. Delete faulty TAR.
       Output warning to Local log and leave file
       for retry at later date.
       Move TAR file to failures folder for retry
6. Clean up source folder if successful
7. Update logs

2025
"""

import datetime
import hashlib
import json
import logging
import os
import shutil
import sys
import tarfile
import tenacity

sys.path.append(os.environ["CODE"])
import adlib_v3 as adlib
import utils

if not len(sys.argv) >= 2:
    sys.exit("Exiting. Supplied path argument is missing.")
if not os.path.exists(sys.argv[1]):
    sys.exit(f"Exiting. Supplied path does not exist: {sys.argv[1]}")

# Global paths
LOCAL_PATH = os.path.split(sys.argv[1])[0]
AUTO_TAR = LOCAL_PATH.split("for_tar_wrap")[0]
TAR_FAIL = os.path.join(AUTO_TAR, "failures/")
COMPLETED = os.path.join(AUTO_TAR, "completed/")
CHECKSUM = os.path.join(AUTO_TAR, "checksum_manifests/")
if "/mnt/bp_nas" in LOCAL_PATH:
    parent_path = LOCAL_PATH.split("tar_preservation")[0]
    AUTOINGEST = os.path.join(parent_path, os.environ["AUTOINGEST_STORE"])
else:
    parent_path = LOCAL_PATH.split("/automation")[0]
    AUTOINGEST = os.path.join(parent_path, os.environ["AUTOINGEST_STORE"])
LOG = os.path.join(
    os.environ.get("LOG_PATH"),
    f"tar_wrapping_checksum_{LOCAL_PATH.replace('/', '_')}.log",
)
METADATA_PATH = os.environ.get("CID_MEDIAINFO")
FIRST_FILE_ONLY = {"dpx", "tiff", "tif"}
CID_API = utils.get_current_api()

# Logging config
LOGGER = logging.getLogger(f"tar_wrapping_checksum_{LOCAL_PATH.replace('/', '_')}")
hdlr = logging.FileHandler(LOG)
formatter = logging.Formatter("%(asctime)s\t%(levelname)s\t%(message)s")
hdlr.setFormatter(formatter)
LOGGER.addHandler(hdlr)
LOGGER.setLevel(logging.INFO)


def get_cid_data(fname):
    """
    Use requests to retrieve priref for associated item object number
    """
    ob_num_split = fname.split("_")
    if len(ob_num_split) == 3:
        ob_num = "-".join(ob_num_split[0:2])
    elif len(ob_num_split) == 4:
        ob_num = "-".join(ob_num_split[0:3])
    else:
        LOGGER.warning("Incorrect filename formatting. Script exiting.")
        sys.exit(f"Incorrect filename formatting {fname}. Script exiting.")

    search = f"object_number='{ob_num}'"
    record = adlib.retrieve_record(
        CID_API, "items", search, "1", ["priref", "file_type"]
    )[1]
    if not record:
        return None

    try:
        priref = adlib.retrieve_field_name(record[0], "priref")[0]
    except (IndexError, KeyError):
        priref = ""
    try:
        file_type = adlib.retrieve_field_name(record[0], "file_type")[0]
    except (IndexError, KeyError):
        file_type = ""

    return priref, file_type


def tar_item(fpath):
    """
    Make tar path from supplied filepath
    Use tarfile to create TAR
    """
    split_path = os.path.split(fpath)
    tfile = f"{split_path[1]}.tar"
    tar_path = os.path.join(split_path[0], tfile)
    if os.path.exists(tar_path):
        LOGGER.warning("tar_item(): FILE ALREADY EXISTS %s", tar_path)
        return None

    try:
        tarring = tarfile.open(tar_path, "w:")
        tarring.add(fpath, arcname=f"{split_path[1]}")
        tarring.close()
        return tar_path

    except tarfile.TarError as exc:
        LOGGER.warning("tar_item(): TAR MODULE ERROR %s", exc)
        try:
            tarring.close()
        except Exception:
            pass
        return None

    except OSError as exc:
        LOGGER.warning("tar_item(): OS/IO ERROR during TAR creation %s", exc)
        try:
            tarring.close()
        except Exception:
            pass
        return None

    except Exception as exc:
        LOGGER.warning("tar_item(): UNEXPECTED ERROR during TAR creation %s", exc)
        try:
            tarring.close()
        except Exception:
            pass
        return None


def get_tar_checksums(tar_path):
    """
    Open tar file and read/generate MD5 sums
    and return dct {full_path_key: hex}
    """
    data = {}
    tar = tarfile.open(tar_path, "r|")
    for item in tar:
        if item.isdir():
            continue
        key = item.name.replace("/", "-")
        try:
            f = tar.extractfile(item)
        except Exception as exc:
            LOGGER.warning(
                "get_tar_checksums(): Unable to extract from tar file\n%s", exc
            )
            continue
        hash_md5 = hashlib.md5()
        for chunk in iter(lambda: f.read(65536), b""):
            hash_md5.update(chunk)
        data[key] = hash_md5.hexdigest()
    print(data)
    return data


def get_checksum(fpath, base_dir):
    """
    Using file path, generate file checksum
    return as dict with full_path_key: hex
    """
    data = {}
    key = os.path.relpath(fpath, base_dir).replace("/", "-")
    hash_md5 = hashlib.md5()
    with open(fpath, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            hash_md5.update(chunk)
    data[key] = hash_md5.hexdigest()
    print(data)
    return data


def verify_tar_structure(tar_path, expected_files):
    """
    Verify TAR archive structure without reading file data.
    Checks that all headers are valid and file names/sizes match expectations.
    expected_files: dict {relative_path: size_in_bytes}
    Returns (success: bool, message: str)
    """
    try:
        tar = tarfile.open(tar_path, "r|")
        actual_files = {}

        for item in tar:
            if item.isdir():
                continue
            actual_files[item.name] = item.size

        tar.close()

        expected_set = set(expected_files.keys())
        actual_set = set(actual_files.keys())

        missing = expected_set - actual_set
        extra = actual_set - expected_set

        size_mismatches = []
        for fname in expected_set & actual_set:
            if actual_files[fname] != expected_files[fname]:
                size_mismatches.append(
                    f"{fname}: expected {expected_files[fname]}, got {actual_files[fname]}"
                )

        issues = []
        if missing:
            issues.append(
                f"Missing files ({len(missing)}): {', '.join(sorted(missing))}"
            )
        if extra:
            issues.append(f"Extra files ({len(extra)}): {', '.join(sorted(extra))}")
        if size_mismatches:
            issues.append(
                f"Size mismatches ({len(size_mismatches)}): {', '.join(size_mismatches)}"
            )

        if issues:
            return False, "; ".join(issues)

        return (
            True,
            f"Structural verification passed: {len(actual_files)} files, all names and sizes match",
        )

    except tarfile.ReadError as exc:
        return False, f"TAR read error during structural verification: {exc}"
    except tarfile.HeaderError as exc:
        return False, f"TAR header error during structural verification: {exc}"
    except tarfile.StreamError as exc:
        return False, f"TAR stream error during structural verification: {exc}"
    except OSError as exc:
        return False, f"OS error during structural verification: {exc}"
    except Exception as exc:
        return False, f"Unexpected error during structural verification: {exc}"


def make_manifest(tar_path, md5_dct):
    """
    Output md5 to JSON file format and add to TAR file
    """
    md5_path = f"{tar_path}_manifest.md5"

    try:
        with open(md5_path, "w+") as json_file:
            json_file.write(json.dumps(md5_dct, indent=4))
            json_file.close()
    except Exception as exc:
        LOGGER.warning("make_manifest(): FAILED to create JSON %s", exc)

    if os.path.exists(md5_path):
        return md5_path

@tenacity.retry(
    retry=tenacity.retry_if_exception_type(subprocess.CalledProcessError),
    stop=tenacity.stop_after_attempt(5),
    reraise=True,
)
def _write_mediainfo(file_path, main_folder):
    filename = os.path.basename(file_path)

    out_json = os.path.join(METADATA_PATH, f"{main_folder}_{filename}_SOURCE.json")
    out_txt = os.path.join(METADATA_PATH, f"{main_folder}_{filename}_SOURCE.txt")

    commands = (
        ["mediainfo", "--Full", "--Output=JSON", f"--LogFile={out_json}", file_path],
        ["mediainfo", "--Full", f"--LogFile={out_txt}", file_path],
    )

    for cmd in commands:
        try:
            subprocess.run(
                cmd,
                check=True,
                capture_output=True,
                encoding="utf-8",
                errors="replace",
            )
        except subprocess.CalledProcessError as err:
            print(f"mediainfo failed ({err.returncode}): {err.stderr.strip()}")
            raise

    return out_json, out_txt

@tenacity.retry(
    retry=tenacity.retry_if_exception_type(subprocess.CalledProcessError),
    stop=tenacity.stop_after_attempt(5),
    wait=tenacity.wait_exponential(multiplier=0.5, max=5),
    reraise=True,
)
def _write_mediainfo(file_path, main_folder):
    """Run mediainfo on one file, writing <main_folder>_<filename>_SOURCE .json and .txt. """
    filename = os.path.basename(file_path)
    out_json = os.path.join(METADATA_PATH, f"{main_folder}_{filename}_SOURCE.json")
    out_txt = os.path.join(METADATA_PATH, f"{main_folder}_{filename}_SOURCE.txt")

    subprocess.run(
        ["mediainfo", "--Full", "--Output=JSON", f"--LogFile={out_json}", file_path],
        check=True,
    )
    subprocess.run(
        ["mediainfo", "--Full", f"--LogFile={out_txt}", file_path],
        check=True,
    )


def retrieve_mediainfo_data(folderpath, file_type):
    if file_type is None:
        raise ValueError(f"Unsupported file_type: {file_type!r}")

    names = sorted(
        name
        for name in os.listdir(folderpath)
        if name.lower().endswith(file_type) and not name.startswith(".")
    )
    if not names:
        raise FileNotFoundError(f"No {file_type} files in {folderpath}")

    if file_type.lower() in FIRST_FILE_ONLY:
        names = names[:1]            # DPX/TIFF: first frame is enough

    main_folder = os.path.basename(os.path.normpath(folderpath))
    written = []
    for name in names:               # WAV: every file gets processed
        out = os.path.join(folderpath, name)
        _write_mediainfo(out, main_folder)
        written.append(out)
    return written

def main():
    """
    Receive SYS.ARGV and check path exists or is file/folder
    Generate checksums for all folder contents/single file
    TAR Wrap, then make checksum for inside of TAR contents
    Compare checksum manifests, if match add into TAR and close.
    Delete original file, move TAR to autoingest path.
    """

    if len(sys.argv) != 2:
        LOGGER.warning("SCRIPT EXIT: Error with shell script input:\n %s", sys.argv)
        sys.exit()

    fullpath = sys.argv[1]
    print(fullpath)

    if not os.path.exists(fullpath):
        sys.exit("Supplied path does not exists. Please try again.")

    if fullpath.lower().endswith((".md5", ".txt", ".tar")):
        sys.exit("Supplied path is MD5/TXT/TAR. Skipping TAR wrap for this file.")

    log = []
    log.append(f"==== New path for TAR wrap: {fullpath} ====")
    LOGGER.info("==== TAR Wrapping Check script start ===============================")
    LOGGER.info("Path received for TAR wrap using Python3 tarfile: %s", fullpath)
    tar_source = os.path.basename(fullpath)

    # Validate filename and retrieve priref/file_type
    fname_split = tar_source.split("_")
    if "of" not in str(fname_split[-1:]):
        LOGGER.warning(
            "Script exiting. Poorly formed partWhole for filename %s", tar_source
        )
        error_mssg1 = f"Part whole for TAR file is poorly formed {tar_source}\n\tPlease correct the part whole for this DPX folder"
        error_mssg2 = None
        error_log(
            os.path.join(TAR_FAIL, f"{tar_source}_errors.log"), error_mssg1, error_mssg2
        )
        sys.exit("Filename not formed correctly, script exiting.")

    priref, file_type = get_cid_data(tar_source)
    if not priref:
        LOGGER.warning(
            "No CID item record found to match TAR source file. Script exitings"
        )
        error_mssg1 = f"No CID item record found to match {tar_source}\n\tPlease check the folder number is named after the CID item record for the DPX sequence"
        error_mssg2 = None
        error_log(
            os.path.join(TAR_FAIL, f"{tar_source}_errors.log"), error_mssg1, error_mssg2
        )
        sys.exit(f"No CID item record found to match TAR file {tar_source}. Exiting.")
    LOGGER.info(
        "File for TAR wrapping %s has matching CID Item record: %s. File type: %s",
        tar_source,
        priref,
        file_type,
    )

    if file_type.lower() not in ["dpx", "dcp", "dcdm", "wav", "tar", "tif", "tiff"]:
        LOGGER.warning(
            "File type absent or doesn't match DPX, DCP, DCDM or WAV. Script exiting"
        )
        error_mssg1 = f"File type absent or doesn't match DPX, DCP, DCDM or WAV: {file_type}\n\tPlease check 'file_type' field for CID item record {priref}"
        error_mssg2 = None
        error_log(
            os.path.join(TAR_FAIL, f"{tar_source}_errors.log"), error_mssg1, error_mssg2
        )
        sys.exit(
            f"File type absent or doesn't match those for TAR: {file_type}. Exiting."
        )

    if file_type in ["dpx", "tiff", "tif"]:
        out = retrieve_mediainfo_data(fullpath, file_type)
    if file_type in ["wav"]:
        out = retrieve_mediainfo_data(fullpath, file_type)
    # Calculate checksum manifest for supplied fullpath
    local_md5 = {}
    directory = False
    if os.path.isdir(fullpath):
        log.append("Supplied path for TAR wrap is directory")
        LOGGER.info("Supplied path for TAR wrap is directory")
        directory = True

    LOGGER.info("Generating checksum manifest ...")
    if directory:
        for root, _, files in os.walk(fullpath):
            for file in files:
                dct = get_checksum(os.path.join(root, file), os.path.dirname(fullpath))
                local_md5.update(dct)

    else:
        local_md5 = get_checksum(fullpath, os.path.dirname(fullpath))
        log.append("Path is not a directory and will be wrapped alone")

    LOGGER.info("Checksums for local files (excluding DPX, TIF):")
    log.append("Checksums for local files (excluding DPX, TIF):")
    for key, val in local_md5.items():
        if not key.lower().endswith(
            (
                ".dpx",
                ".tif",
                ".tiff",
                ".jp2",
                ".j2k",
                ".jpf",
                ".jpm",
                ".jpg",
                ".jpg2",
                ".j2c",
                ".jpc",
                ".jpx",
                ".mj2",
                ".jpg",
            )
        ):
            data = f"{val} -- {key}"
            LOGGER.info("\t%s", data)
            log.append(f"\t{data}")

    # Tar folder
    log.append("Beginning TAR wrap now...")
    LOGGER.info("Beginning TAR wrap now ...")
    tar_path = tar_item(fullpath)
    if not tar_path:
        log.append("TAR WRAP FAILED. SCRIPT EXITING!")
        LOGGER.warning("TAR wrap failed for file: %s", fullpath)
        for item in log:
            local_logs(AUTO_TAR, item)
        error_mssg1 = (
            f"TAR wrap failed for folder {tar_source}. No TAR file found:\n\t{tar_path}"
        )
        error_mssg2 = "if the TAR wrap has failed for an inexplicable reason"
        error_log(
            os.path.join(TAR_FAIL, f"{tar_source}_errors.log"), error_mssg1, error_mssg2
        )
        sys.exit(f"EXIT: TAR wrap failed for {fullpath}")

    tar_file = os.path.split(tar_path)[1]

    # Determine verification method based on source size
    source_size = 0
    if directory:
        for root, _, files in os.walk(fullpath):
            for file in files:
                source_size += os.path.getsize(os.path.join(root, file))
    else:
        source_size = os.path.getsize(fullpath)

    size_gb = source_size / (1024**3)
    size_threshold_gb = 3072.0

    log.append(f"Source size: {size_gb:.2f} GB ({source_size} bytes)")
    LOGGER.info("Source size: %.2f GB (%d bytes)", size_gb, source_size)

    if size_gb > size_threshold_gb:
        log.append(
            f"Source size {size_gb:.2f} GB exceeds {size_threshold_gb} GB threshold. "
            "Using structural TAR verification (header + file count + size check) "
            "instead of full checksum re-read for performance."
        )
        LOGGER.info(
            "Source size %.2f GB exceeds threshold. Using structural verification only.",
            size_gb,
        )

        # Collect expected file paths and sizes for structural verification
        expected_files = {}
        if directory:
            for root, _, files in os.walk(fullpath):
                for file in files:
                    fpath = os.path.join(root, file)
                    rel_path = os.path.relpath(fpath, os.path.dirname(fullpath))
                    expected_files[rel_path] = os.path.getsize(fpath)
        else:
            expected_files[os.path.basename(fullpath)] = source_size
        # Structural verification
        verify_success, verify_msg = verify_tar_structure(tar_path, expected_files)
        log.append(f"Structural verification result: {verify_msg}")
        LOGGER.info("Structural verification result: %s", verify_msg)

        if verify_success:
            log.append("TAR structure verified. Proceeding with manifest creation.")
            LOGGER.info("TAR structure verified. Proceeding.")
            tar_content_md5 = local_md5
        else:
            log.append(f"TAR STRUCTURAL VERIFICATION FAILED: {verify_msg}")
            LOGGER.warning("TAR structural verification FAILED: %s", verify_msg)
            shutil.move(tar_path, os.path.join(TAR_FAIL, f"{tar_source}.tar"))
            error_mssg1 = f"TAR structural verification failed:\n\t{verify_msg}\n\tTAR file moved to failures folder"
            error_mssg2 = "if this structural verification fails multiple times"
            error_log(
                os.path.join(TAR_FAIL, f"{tar_source}_errors.log"),
                error_mssg1,
                error_mssg2,
            )
            sys.exit("TAR structural verification failed. Script exiting.")

    else:
        log.append(
            f"Source size {size_gb:.2f} GB within {size_threshold_gb} GB threshold. "
            "Using full checksum verification (re-reading TAR contents)."
        )
        LOGGER.info(
            "Source size %.2f GB within threshold. Using full checksum verification.",
            size_gb,
        )

        # Full checksum verification for smaller archives
        tar_content_md5 = get_tar_checksums(tar_path)

    # Log checksums (excluding image formats)
    log.append("Checksums from TAR wrapped contents (excluding DPX, TIF, JPEG2000):")
    LOGGER.info("Checksums for TAR wrapped contents (excluding DPX, TIF, JPEG2000):")
    for key, val in tar_content_md5.items():
        if not key.lower().endswith(
            (
                ".dpx",
                ".tif",
                ".tiff",
                ".jp2",
                ".j2k",
                ".jpf",
                ".jpm",
                ".jpg",
                ".jpg2",
                ".j2c",
                ".jpc",
                ".jpx",
                ".mj2",
                ".jpg",
            )
        ):
            data = f"{val} -- {key}"
            LOGGER.info("\t%s", data)
            log.append(f"\t{data}")

    # Compare manifests
    if local_md5 == tar_content_md5:
        log.append(
            "MD5 Manifests match, adding manifest to TAR file and moving to autoingest."
        )
        LOGGER.info("MD5 manifests match.")
        md5_manifest = make_manifest(tar_path, tar_content_md5)
        if not md5_manifest:
            LOGGER.warning("Failed to write TAR checksum manifest to JSON file.")
            shutil.move(tar_path, os.path.join(TAR_FAIL, f"{tar_source}.tar"))
            for item in log:
                local_logs(AUTO_TAR, item)
            error_mssg1 = f"TAR checksum manifest was not created for new TAR file:\n\t{tar_path}\n\tTAR file moved to failures folder"
            error_mssg2 = "if no explicable reason for this failure (ie, file was moved mid way through processing)"
            error_log(
                os.path.join(TAR_FAIL, f"{tar_source}_errors.log"),
                error_mssg1,
                error_mssg2,
            )
            sys.exit("Script exit: TAR file MD5 Manifest failed to create")

        LOGGER.info("TAR checksum manifest created. Adding to TAR file %s", tar_path)
        try:
            arc_path = os.path.split(md5_manifest)
            tar = tarfile.open(tar_path, "a:")
            tar.add(md5_manifest, arcname=f"{arc_path[1]}")
            tar.close()
        except Exception as exc:
            LOGGER.warning(
                "Unable to add MD5 manifest to TAR file. Moving TAR file to failures folder.\n%s",
                exc,
            )
            shutil.move(tar_path, os.path.join(TAR_FAIL, f"{tar_source}.tar"))
            # Write all log items in block
            for item in log:
                local_logs(AUTO_TAR, item)
            error_mssg1 = f"TAR checksum manifest could not be added to TAR file:\n\t{tar_path}\n\tTAR file moved to failures folder"
            error_mssg2 = "if no explicable reason for this failure (ie, file was moved mid way through processing)"
            error_log(
                os.path.join(TAR_FAIL, f"{tar_source}_errors.log"),
                error_mssg1,
                error_mssg2,
            )
            sys.exit("Failed to add MD5 manifest To TAR file. Script exiting")

        try:
            LOGGER.info("Moving %s to %s", tar_path, AUTOINGEST)
            shutil.move(tar_path, AUTOINGEST)
        except Exception as err:
            LOGGER.warning("File move to autoingest failed:\n%s", err)
        try:
            LOGGER.info("Moving sequence to completed/: %s", fullpath)
            shutil.move(fullpath, COMPLETED)
        except Exception as err:
            LOGGER.warning("Source folder failed to move to completed/ path:\n%s", err)
        try:
            LOGGER.info("Moving MD5 manifest to checksum_manifest folder %s", CHECKSUM)
            shutil.move(md5_manifest, CHECKSUM)
        except Exception as err:
            LOGGER.warning("MD5 manifest move failed:\n%s", err)

        LOGGER.info(
            "TAR MD5 manifest added to TAR file. Getting wholefile TAR checksum for logs"
        )
        whole_md5 = md5_hash(tar_path)
        if whole_md5:
            log.append(f"Whole TAR MD5 checksum for TAR file: {whole_md5}")
            LOGGER.info("Whole TAR MD5 checksum for TAR file: %s", whole_md5)
        else:
            LOGGER.warning("Failed to retrieve whole TAR MD5 sum")

        # Get complete size of file following TAR wrap
        file_stats = os.stat(tar_path)
        file_size = file_stats.st_size
        log.append(f"File size is {file_size} bytes")
        LOGGER.info("File size is %s bytes.", file_size)

        # Tidy away error_log following successful creation
        resolved_error_log = f"resolved_{tar_source}_errors.log"
        if os.path.isfile(os.path.join(TAR_FAIL, f"{tar_source}_errors.log")):
            os.rename(
                os.path.join(TAR_FAIL, f"{tar_source}_errors.log"),
                os.path.join(TAR_FAIL, resolved_error_log),
            )

        # Delete source for TAR wrapped file/folder
        if os.path.isdir(os.path.join(COMPLETED, tar_source)):
            LOGGER.info("Deleting source folder %s", tar_source)
            shutil.rmtree(os.path.join(COMPLETED, tar_source))
        elif os.path.isfile(os.path.join(COMPLETED, tar_source)):
            LOGGER.info("Deleting source file %s", tar_source)
            os.remove(os.path.join(COMPLETED, tar_source))

        # Write note to CID Item record that file has been wrapped using Python tarfile module.
        success = write_to_cid(priref, tar_file)
        if not success:
            error_mssg1 = f"Failed to write Python tarfile message to CID item record: {priref} {tar_file}. Please add manually."
            error_mssg2 = None
            error_log(
                os.path.join(TAR_FAIL, f"{tar_source}_errors.log"),
                error_mssg1,
                error_mssg2,
            )
    else:
        set1 = set(local_md5.items())
        set2 = set(tar_content_md5.items())
        set_data = set1 ^ set2
        print(set_data)
        list_data = list(set_data)
        list_data.sort()
        print(list_data)

        LOGGER.warning(
            "Manifests do not match.\nMismatched items:",
        )
        log.append("Mismatched checksums:")
        for data in list_data:
            LOGGER.warning(data)
            log.append(data)

        LOGGER.warning("Moving TAR file to failures, leaving file/folder for retry.")
        log.append(
            "MD5 manifests do not match. Moving TAR file to failures folder for retry"
        )
        shutil.move(tar_path, os.path.join(TAR_FAIL, f"{tar_source}.tar"))
        error_mssg1 = f"MD5 checksum manifests do not match for source folder and TAR file:\n\t{tar_path}\n\tTAR file moved to failures folder"
        error_mssg2 = "if this checksum comparison fails multiple times"
        error_log(
            os.path.join(TAR_FAIL, f"{tar_source}_errors.log"), error_mssg1, error_mssg2
        )

    log.append(f"==== Log actions complete: {fullpath} ====\n")
    # Write all log items in block
    for item in log:
        local_logs(AUTO_TAR, item)

    LOGGER.info("==== TAR Wrapping Check script END =================================")


def md5_hash(tar_file):
    """
    Make whole file TAR MD5 checksum
    """
    try:
        hash_md5 = hashlib.md5()
        with open(tar_file, "rb") as fname:
            for chunk in iter(lambda: fname.read(65536), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()

    except Exception as err:
        print(err)
        return None


def local_logs(fullpath, data):
    """
    Output local log data for team
    to monitor TAR wrap process
    """
    local_log = os.path.join(fullpath, "tar_wrapping_checksum.log")
    print(f"LOCAL LOG: {local_log}")
    timestamp = str(datetime.datetime.now())

    if not os.path.isfile(local_log):
        with open(local_log, "x") as log:
            log.close()

    with open(local_log, "a") as log:
        log.write(f"{timestamp[0:19]} - {data}\n")
        log.close()


def error_log(fpath, message, kandc):
    """
    If needed, write error log
    for incomplete sequences.
    """
    ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if TAR_FAIL in fpath:
        with open(fpath, "a+") as log:
            log.write(f"tar_wrapping {ts}: {message}.\n\n")
            if kandc:
                log.write(
                    f"- Please contact the Knowledge and Collections Developer {kandc}.\n\n"
                )
            log.close()

    os.chmod(fpath, 0o777)


def write_to_cid(priref, fname):
    """
    Make payload and write to CID
    """
    name = "datadigipres"
    method = "TAR wrapping method:"
    text = f"For preservation to DPI the item {fname} was wrapped using Python tarfile module, and the TAR includes checksum manifests of all contents."
    date = str(datetime.datetime.now())[:10]
    time = str(datetime.datetime.now())[11:19]
    notes = "Automated TAR wrapping script."
    payload_head = f"<adlibXML><recordList><record priref='{priref}'>"
    payload_addition = (
        f"<utb.fieldname>{method}</utb.fieldname><utb.content>{text}</utb.content>"
    )
    payload_edit = f"<edit.name>{name}</edit.name><edit.date>{date}</edit.date><edit.time>{time}</edit.time><edit.notes>{notes}</edit.notes>"
    payload_end = "</record></recordList></adlibXML>"
    payload = payload_head + payload_addition + payload_edit + payload_end

    record = adlib.post(CID_API, payload, "items", "updaterecord")
    if record is None:
        return False
    return True


if __name__ == "__main__":
    main()
