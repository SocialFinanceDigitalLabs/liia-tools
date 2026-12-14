import os
import re

import pandas as pd
from dagster import In, Out, get_dagster_logger, op
from decouple import config as env_config
from fs.base import FS
from ruamel.yaml import YAML

from liiatools.cans_pipeline.cans_dataset_join import join_episodes_data
from liiatools.cans_pipeline.spec import (
    load_category_mapping,
    load_summary_sheet_column_order,
    load_summary_sheet_mapping,
)
from liiatools.cans_pipeline.summary_sheet_mapping import (
    add_summary_sheet_columns,
    map_summary_planning,
)
from liiatools.common import pipeline as pl
from liiatools.common.constants import SessionNamesCANSMapping
from liiatools.common.data import DataContainer
from liiatools.common.pipeline import open_file
from liiatools_pipeline.assets.common import shared_folder, workspace_folder
from liiatools_pipeline.ops.common_config import CdmConfig
from liiatools_pipeline.util.utility import opendir_location

yaml = YAML()

log = get_dagster_logger()


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_summary_cans_session_folder() -> FS:
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCANSMapping
    )
    """
    Create CANS session folder and move required files for mapping into it
    """
    log.info("Creating CANS session folder")
    session_folder = session_folder.opendir(SessionNamesCANSMapping.INCOMING_FOLDER)

    current_folder = opendir_location(workspace_folder(), "current/cans/PAN")
    pl.move_files_for_sharing(
        current_folder,
        session_folder,
    )

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def cans_summary_sheet_mapping(
    session_folder: FS,
):
    """
    Add CANS Summary sheet mapping columns to CANS files
    and export enriched files to shared folder
    """
    files = session_folder.listdir("/")
    log.info(f"Files in session folder: {files}")

    mapping = load_summary_sheet_mapping()
    column_order = load_summary_sheet_column_order()

    for file in files:
        log.info(f"Adding Summary Sheet mapping for {file}")
        # assign name of file without suffix
        name, _ = os.path.splitext(file)
        # get table name from file name
        table_name = "_".join(name.split("_")[-2:])
        # fetch the correct mapping for the table
        file_mapping = mapping[table_name]
        file_column_order = column_order[table_name]

        data = open_file(session_folder, file)

        try:
            data = add_summary_sheet_columns(data, file_mapping, file_column_order)
        except TypeError as err:
            log.error(f"Summary sheet mapping failed: {err}")

        data = DataContainer({f"ENRICHED_{name}": data})

        log.info(f"Writing Enriched CANS output to shared folder for {file}")
        output_folder = shared_folder()
        data.export(output_folder, "", "csv")

        log.info(f"Writing Enriched CANS output to reports folder for {file}")
        reports_folder = opendir_location(workspace_folder(), "current/cans").makedirs(
            "ENRICHED", recreate=True
        )
        data.export(reports_folder, "", "csv")


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_transform_cans_session_folder() -> FS:
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCANSMapping
    )
    """
    Create CANS session folder and move required files for mapping into it
    """
    log.info("Creating CANS session folder")
    session_folder = session_folder.opendir(SessionNamesCANSMapping.INCOMING_FOLDER)

    current_folder = opendir_location(workspace_folder(), "current/cans/CDM")
    pl.move_files_for_sharing(
        current_folder,
        session_folder,
    )

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def transform_cans_data(
    session_folder: FS,
):
    """
    Transform CANS data by pivoting it to be vertical instead of horizontal.
    It then applies the category mapping (getting the CANS category for each subcategory)
    and the summary sheet mapping to the pivoted data.
    This is a prerequisite step before the CDM_CANS output can be created.
    Outputs only go to the workspace folder (not the shared folder).
    """
    files = session_folder.listdir("/")
    log.info(f"Files in session folder: {files}")

    category_mapping = load_category_mapping()
    summary_sheet_mapping = load_summary_sheet_mapping()

    pan_cans = pd.DataFrame()

    for file in files:
        log.info(f"Transforming CANS data for {file}")
        # assign name of file without suffix
        name, _ = os.path.splitext(file)
        # get table name from file name
        table_name = "_".join(name.split("_")[-2:])
        # fetch the correct mapping for the table
        file_category_mapping = category_mapping[table_name]
        file_summary_sheet_mapping = summary_sheet_mapping[table_name]

        data = open_file(session_folder, file)

        # Align Youth Unique ID with Child Unique ID for merging
        if table_name == "6_21":
            data["Child Unique ID"] = data["Youth Unique ID"]

        try:
            subcategory_cols = [col for col in file_category_mapping if col in data.columns]

            vertical_cans = data.melt(
                id_vars=["Child Unique ID", "Assessment Date", "LA", "Month", "Year"],
                value_vars=subcategory_cols,
                var_name="CANS subcategory",
                value_name="Score",
            )
            vertical_cans["CANS category"] = vertical_cans["CANS subcategory"].map(file_category_mapping)
            vertical_cans = vertical_cans[["Child Unique ID", "Assessment Date", "CANS category", "CANS subcategory", "Score", "LA", "Month", "Year"]]

            # Replace empty strings with NA and drop rows with NA in the "Score" column
            vertical_cans["Score"] = vertical_cans["Score"].replace(r"^\s*$", pd.NA, regex=True)
            vertical_cans = vertical_cans.dropna(subset=["Score"])

            vertical_cans["Summary for Planning"] = vertical_cans.apply(
                map_summary_planning,
                axis=1,
                args=(file_summary_sheet_mapping,),
            )

            vertical_cans = vertical_cans.sort_values(by=["Child Unique ID", "Assessment Date"])

            pan_cans = pd.concat([pan_cans, vertical_cans], ignore_index=True)

        except TypeError as err:
            log.error(f"Transforming CANS data failed: {err}")

    data = DataContainer({"TRANSFORMED_cans": pan_cans})

    cans_reports_folder = workspace_folder().makedirs("current/cans/TRANSFORMED", recreate=True)
    existing_report_files = cans_reports_folder.listdir("/")
    pl.remove_files("TRANSFORMED_cans", existing_report_files, cans_reports_folder)

    log.info(f"Exporting Common Data Model CANS output to workspace folder for {file}")
    data.export(cans_reports_folder, "", "csv")


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_cdm_cans_session_folder() -> FS:
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCANSMapping
    )
    """
    Create CANS session folder and move required files for mapping into it
    """
    log.info("Creating CANS session folder")
    session_folder = session_folder.opendir(SessionNamesCANSMapping.INCOMING_FOLDER)

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    current_folder = opendir_location(workspace_folder(), "current/cans/TRANSFORMED")
    pl.move_files_for_sharing(
        current_folder,
        session_folder,
    )

    if "ssda903" in allowed_datasets:
        ssda903_reports_folder = opendir_location(workspace_folder(), "current/ssda903/CDM")
        pl.move_files_for_sharing(
            ssda903_reports_folder,
            session_folder,
            required_table_id=["episodes"],
            )

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def joins_cdm_cans(
    session_folder: FS
):
    log.info("Checking necessary files are present...")
    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    # CANS file patterns
    cans_pattern = re.compile(r"TRANSFORMED_cans")

    # SSDA903 file patterns
    episodes_pattern = re.compile(r"episodes")

    files = session_folder.listdir("/")

    log.info("Removing existing CDM_CANS file from the shared folder before processing a new one")
    existing_cdm_child_files = shared_folder().listdir("/")
    pl.remove_files("CDM_CANS", existing_cdm_child_files, shared_folder())

    cans = next((f for f in files if cans_pattern.search(f)), None)

    if cans is None:
        log.error("No CANS file to open. Exiting run as CANS file not available")
        return

    # If no SSDA903 terminate process
    if not any(
        pattern.search(f) for f in files for pattern in [episodes_pattern]):
        log.error("No SSDA903 files found: terminating process.")
        return

    # Open the CANS files
    cans = open_file(session_folder, cans)

    # Check and process SSDA903 episodes file
    if "ssda903" in allowed_datasets:
        log.info("Joining CANS data with SSDA903 episodes data")
        episodes_file = next(f for f in files if episodes_pattern.search(f))
        episodes = open_file(session_folder, episodes_file)
        cans = join_episodes_data(cans, episodes)

    # Export CANS files
    cans_dc = DataContainer({"CDM_CANS": cans})
    log.info("Writing joined CANS file output to shared folder")
    cans_dc.export(shared_folder(), "", "csv")