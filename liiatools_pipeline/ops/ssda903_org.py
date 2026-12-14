import re

import pandas as pd
from dagster import In, Out, get_dagster_logger, op
from decouple import config as env_config
from fs import errors
from fs.base import FS
from pandas.tseries.offsets import MonthEnd

from liiatools.cans_pipeline.spec import load_summary_sheet_column_order
from liiatools.common import pipeline as pl
from liiatools.common.constants import (
    SessionNamesCDMChildJoins,
    SessionNamesCDMCommissioningJoins,
    SessionNamesCDMSufficiencyJoins,
    SessionNamesSufficiency,
)
from liiatools.common.data import DataContainer
from liiatools.ssda903_pipeline.ssda903_dataset_join import (
    join_dol_data,
    join_header_data,
    join_latest_cans_data,
    join_latest_episodes_data,
    join_latest_oc2_data,
    join_latest_placements_standard_data,
    join_latest_pnw_data,
    join_latest_uasc_data,
    join_placements_standard_data,
    join_pnw_data,
    join_uasc_data,
)
from liiatools.ssda903_pipeline.sufficiency_transform import (
    dict_to_dfs,
    ofsted_transform,
    ons_transform,
    open_file,
    postcode_transform,
    ss903_transform,
)
from liiatools_pipeline.assets.common import (
    shared_folder,
    workspace_folder,
)
from liiatools_pipeline.assets.external_dataset import external_data_folder
from liiatools_pipeline.ops.common_config import CdmConfig
from liiatools_pipeline.util.utility import opendir_location

log = get_dagster_logger()

@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_sufficiency_session_folder() -> FS:
    """Create a session, ensuring the sufficiency reports folder exists."""
    log.info("Creating session folder...")
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesSufficiency
    )
    session_folder = session_folder.opendir(SessionNamesSufficiency.INCOMING_FOLDER)

    reports_folder = workspace_folder().makedirs(
        "current/ssda903/SUFFICIENCY", recreate=True
    )
    log.info("Moving 903 input files for sufficiency to session folder")
    pl.move_files_for_sharing(
        reports_folder, session_folder, required_table_id=["episodes", "header", "uasc"]
    )

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def create_dim_fact_tables(
    session_folder: FS,
):
    # Check that the files necessary for the job are in the folder
    log.info("Checking required input files are all present")
    episodes = re.compile(r"episodes")
    header = re.compile(r"header")
    uasc = re.compile(r"uasc")
    pattern_list = [episodes, header, uasc]

    files = session_folder.listdir("/")

    all_files_present = all(
        any(pattern.search(filename) for filename in files) for pattern in pattern_list
    )

    # Run the data transformation if all necessary files are present
    if all_files_present:
        log.info("All 903 input files present in session folder; proceeding to data transformation")
        ext_folder = external_data_folder()
        output_folder = shared_folder()

        # Create dictionary to store tables, starting with basic dim tables
        dim_tables = dict_to_dfs()

        # Create dimONSArea table
        # Open external file
        try:
            ONSArea = open_file(ext_folder, "ONS_Area.csv")
        except errors.ResourceNotFound as err:
            log.error(f"No ONS_Area file to open: {err}")
            log.info("Exiting run as external dataset resources not available")
            return
        
        # Transform ONSArea table
        ONSArea = ons_transform(ONSArea)
        log.info("Creating dimONSArea table")
        dim_tables["dimONSArea"] = ONSArea

        # Create dimPostcode table
        # Open external file
        try:
            Postcode = open_file(ext_folder, "ONSPD_reduced_to_postcode_sector.csv")
        except errors.ResourceNotFound as err:
            log.error(f"No ONSPD postcode file to open: {err}")
            log.info("Exiting run as external dataset resources not available")
            return
                    
        # Transform Postcode table
        Postcode = postcode_transform(Postcode)
        log.info("Creating dimPostcode table")
        dim_tables["dimPostcode"] = Postcode

        # Create dimOfstedProvider and factOfstedInspection tables
        # Open and transform files
        OfstedProvider, factOfstedInspection = ofsted_transform(ext_folder, ONSArea, log)
        if OfstedProvider is None and factOfstedInspection is None:
            log.info("Terminating process")
            return
        
        log.info("Creating dimOfstedProvider table")
        dim_tables["dimOfstedProvider"] = OfstedProvider
        log.info("Creating factOfstedInspection table")
        dim_tables["factOfstedInspection"] = factOfstedInspection

        # Create dimLookedAfterChild and factEpisode table
        # Open ssda903 files
        LookedAfterChild = open_file(session_folder, "ssda903_header.csv")
        UASC = open_file(session_folder, "ssda903_uasc.csv")
        Episode = open_file(session_folder, "ssda903_episodes.csv")

        # Transform tables
        LookedAfterChild, factEpisode = ss903_transform(
            LookedAfterChild, UASC, ONSArea, Episode, Postcode, OfstedProvider
        )
        log.info("Creating dimLookedAfterChild table")
        dim_tables["dimLookedAfterChild"] = LookedAfterChild
        log.info("Creating factEpisode table")
        dim_tables["factEpisode"] = factEpisode

        # Export tables
        dim_tables = DataContainer(dim_tables)

        reports_folder = workspace_folder().opendir("current/ssda903/SUFFICIENCY")
        log.info("Exporting output tables to org current folder")
        dim_tables.export(reports_folder, "", "csv")

        log.info("Exporting output tables to org shared folder")
        dim_tables.export(output_folder, "", "csv")

    # If three 903 input files not present, terminate process with log
    else:
        log.info("903 input files for sufficiency not all present: terminating process")


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_cdm_sufficiency_join_session_folder(config: CdmConfig) -> FS:
    log.info("Creating session folder...")
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCDMSufficiencyJoins
    )

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    log.info("Opening incoming folder...")
    session_folder = session_folder.opendir(SessionNamesCDMSufficiencyJoins.INCOMING_FOLDER)

    ssda903_reports_folder = opendir_location(workspace_folder(), "current/ssda903/CDM")
    pl.move_files_for_sharing(
        ssda903_reports_folder,
        session_folder,
        required_table_id=["episodes", "header", "uasc", "deprivation_of_liberty_order"],
        )

    if "pnw_census" in allowed_datasets and "pnw_census" in config.datasets:
        pnw_census_reports_folder = opendir_location(workspace_folder(), "current/pnw_census/CDM")
        pl.move_files_for_sharing(pnw_census_reports_folder, session_folder)

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_reports_folder = opendir_location(workspace_folder(), "current/placements_standard/CDM")
        pl.move_files_for_sharing(placements_standard_reports_folder, session_folder)

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def joins_cdm_sufficiency(
    session_folder: FS,
    config: CdmConfig
):
    log.info("Checking necessary files are present...")
    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    # SSDA903 file patterns
    episodes_pattern = re.compile(r"episodes")
    header_pattern = re.compile(r"header")
    uasc_pattern = re.compile(r"uasc")
    dol_pattern = re.compile(r"deprivation_of_liberty_order")

    # PNW file pattern
    pnw_pattern = re.compile(r"pnw")

    # Placements standard file patterns
    placements_standard_pattern = re.compile(r"placements_standard")

    files = session_folder.listdir("/")

    log.info("Removing existing CDM_SUFFICIENCY file from the shared folder before processing a new one")
    existing_cdm_sufficiency_files = shared_folder().listdir("/")
    pl.remove_files("CDM_SUFFICIENCY", existing_cdm_sufficiency_files, shared_folder())

    episodes_file = next((f for f in files if episodes_pattern.search(f)), None)

    if episodes_file is None:
        log.error("No SSDA903 episodes file to open. Exiting run as SSDA903 episodes file not available")
        return

    ssda903_patterns = [
        header_pattern,
        uasc_pattern,
        dol_pattern,
    ]

    # If no SSDA903, PNW or Placements Standard files, terminate process
    if not any(
        any(pattern.search(f) for f in files) for pattern in ssda903_patterns
    ) and not any(pattern.search(f) for f in files for pattern in [placements_standard_pattern]
    ) and not any(pattern.search(f) for f in files for pattern in [pnw_pattern]):
        log.error("No SSDA903, PNW or Placements Standard files found: terminating process.")
        return

    # Open the SSDA903 episodes file
    episodes = open_file(session_folder, episodes_file)
    episodes_columns = [
        "EPISODE_ID",
        "CHILD",
        "DECOM",
        "RNE",
        "LS",
        "CIN",
        "PLACE",
        "PLACE_PROVIDER",
        "DEC",
        "REC",
        "REASON_PLACE_CHANGE",
        "HOME_POST",
        "PL_POST",
        "PL_HOST",
        "URN",
        "DISTANCE",
        "LA",
        "YEAR"
        ]
    episodes = episodes[episodes_columns]
    episodes = episodes.rename(columns={"YEAR": "903_YEAR"})

    # Check and process each SSDA903 file type
    if any(header_pattern.search(f) for f in files):
        log.info("Joining SSDA903 header data with SSDA903 episodes data")
        header_file = next(f for f in files if header_pattern.search(f))
        header = open_file(session_folder, header_file)
        episodes = join_header_data(header, episodes)
    else:
        log.error("No 903 header data to join")
        empty_header_cols = ["SEX", "ETHNIC", "DOB"]
        for col in empty_header_cols:
            episodes[col] = None

    if any(uasc_pattern.search(f) for f in files):
        log.info("Joining SSDA903 UASC data with SSDA903 episodes data")
        uasc_file = next(f for f in files if uasc_pattern.search(f))
        uasc = open_file(session_folder, uasc_file)
        episodes = join_uasc_data(uasc, episodes)
    else:
        log.error("No 903 uasc data to join")
        empty_uasc_cols = ["DUC"]
        for col in empty_uasc_cols:
            episodes[col] = None

    if any(dol_pattern.search(f) for f in files):
        log.info("Joining SSDA903 deprivation of liberty order data with SSDA903 episodes data")
        dol_file = next(f for f in files if dol_pattern.search(f))
        dol = open_file(session_folder, dol_file)
        episodes = join_dol_data(dol, episodes)
    else:
        log.error("No 903 deprivation of liberty order data to join")
        empty_dol_cols = ["DOL"]
        for col in empty_dol_cols:
            episodes[col] = None

    if "pnw_census" in allowed_datasets and "pnw_census" in config.datasets:
        pnw_join_columns = [
            "Type of provision",
            "Primary Registration type",
            "Registration type",
            "Primary Placing at Distance Reason",
            "Placing at Distance Reason",
            "Month",
            "Year"
            ]
        # Applied after the join, and to the blank columns, so output headers match either way
        pnw_column_renames = {"Month": "PNW_Month", "Year": "PNW_Year"}
        # Check and process the PNW Census file
        if any(pnw_pattern.search(f) for f in files):
            log.info("Joining PNW Census data with SSDA903 episodes data")
            pnw_census_file = next(f for f in files if pnw_pattern.search(f))
            pnw_census = open_file(session_folder, pnw_census_file)

            # Derive 'snapshot' date used in every table join equal to the last day of the snapshot month
            pnw_census["snapshot_date"] = pd.to_datetime(
                pnw_census[["Year", "Month"]].assign(day=1)
            ) + MonthEnd(0)

            episodes = join_latest_pnw_data(pnw_census, episodes, pnw_join_columns)
            episodes = episodes.rename(columns=pnw_column_renames)
        else:
            log.error("No PNW Census data to join")
            for col in pnw_join_columns:
                episodes[pnw_column_renames.get(col, col)] = None

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_join_columns = [
                "when_placement_is_needed_by",
                "number_of_siblings_to_place_with",
                "communication_language_learning_needs",
                "specific_communication_and_language_requirements",
                "adaptation_to_the_home",
                "cultural_needs",
                "who_can_the_child_be_cared_for_alongside",
                "can_child_live_with_pets",
                "additional_support",
                "mental_health_diagnosis",
                "open_to_CAMHS",
                "neurodevelopmental_diagnosis",
                "needs_assessment",
                "foster_care_suitability",
                "residential_care_suitability",
                "supported_accommodation_suitability",
                "risk_to_child_self_harm",
                "risk_to_child_criminal_exploitation",
                "risk_to_child_drug_and_alcohol_use",
                "risk_to_child_eating_disorder",
                "risk_to_child_going_missing",
                "risk_to_others_physical_harm",
                "risk_to_others_sexual_harm",
                "risk_to_others_fire_setting",
                "risk_to_others_harm_to_animals",
                "risk_to_others_criminal_exploitation",
                "placement_search_foster_total_number",
                "placement_search_foster_U4",
                "placement_search_foster_U5",
                "placement_search_foster_U6",
                "placement_search_supported_accommodation_total_number",
                "placement_search_supported_accommodation_solo",
                "placement_search_supported_accommodation_shared_lac",
                "placement_search_supported_accommodation_shared_other",
                "placement_search_supported_accommodation_shared_lodgings",
                "placement_search_residential_total_number",
                "placement_search_residential_ebd",
                "placement_search_residential_mhd",
                "placement_search_residential_si",
                "placement_search_residential_alc",
                "placement_search_residential_drug",
                "placement_search_residential_ld",
                "placement_search_residential_pd",
                "placement_type_offers",
                "placement_sourced",
                "preferability_of_placement_location",
                "placement_location_non_preferable_reason",
                "education_continuity",
                "how_many_siblings_were_placed_together",
                "Month",
                "Year"
                ]
        # Applied after the join, and to the blank columns, so output headers match either way
        placements_standard_column_renames = {"Month": "placements_standard_Month", "Year": "placements_standard_Year"}
        # Check and process the Placement Standard file
        if any(placements_standard_pattern.search(f) for f in files):
            log.info("Joining Placement Standard data with SSDA903 episodes data")
            placements_standard_file = next(f for f in files if placements_standard_pattern.search(f))
            placements_standard = open_file(session_folder, placements_standard_file)

            episodes = join_placements_standard_data(placements_standard, episodes, placements_standard_join_columns)
            episodes = episodes.rename(columns=placements_standard_column_renames)
        else:
            log.error("No Placements Standard data to join")
            for col in placements_standard_join_columns:
                episodes[placements_standard_column_renames.get(col, col)] = None

    # Export Episodes file
    episodes_dc = DataContainer({"CDM_SUFFICIENCY": episodes})
    log.info("Writing joined episodes output to shared folder")
    episodes_dc.export(shared_folder(), "", "csv")


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_cdm_commissioning_join_session_folder(config: CdmConfig) -> FS:
    log.info("Creating session folder...")
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCDMCommissioningJoins
    )

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    log.info("Opening incoming folder...")
    session_folder = session_folder.opendir(SessionNamesCDMCommissioningJoins.INCOMING_FOLDER)

    ssda903_reports_folder = opendir_location(workspace_folder(), "current/ssda903/CDM")
    pl.move_files_for_sharing(
        ssda903_reports_folder,
        session_folder,
        required_table_id=["episodes"],
        )

    if "pnw_census" in allowed_datasets and "pnw_census" in config.datasets:
        pnw_census_reports_folder = workspace_folder().makedirs("current/pnw_census/TRANSFORMED", recreate=True)
        pl.move_files_for_sharing(pnw_census_reports_folder, session_folder)

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_reports_folder = opendir_location(workspace_folder(), "current/placements_standard/CDM")
        pl.move_files_for_sharing(placements_standard_reports_folder, session_folder)

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def joins_cdm_commissioning(
    session_folder: FS,
    config: CdmConfig
):
    log.info("Checking necessary files are present...")
    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    # SSDA903 file patterns
    episodes_pattern = re.compile(r"episodes")

    # PNW file pattern
    pnw_pattern = re.compile(r"pnw")

    # Placements standard file patterns
    placements_standard_pattern = re.compile(r"placements_standard")

    files = session_folder.listdir("/")

    log.info("Removing existing CDM_COMMISSIONING file from the shared folder before processing a new one")
    existing_cdm_commissioning_files = shared_folder().listdir("/")
    pl.remove_files("CDM_COMMISSIONING", existing_cdm_commissioning_files, shared_folder())

    episodes_file = next((f for f in files if episodes_pattern.search(f)), None)

    if episodes_file is None:
        log.error("No SSDA903 episodes file to open. Exiting run as SSDA903 episodes file not available")
        return

    # If no PNW or Placements Standard files, terminate process
    if not any(
        pattern.search(f) for f in files for pattern in [placements_standard_pattern]
    ) and not any(pattern.search(f) for f in files for pattern in [pnw_pattern]):
        log.error("No PNW or Placements Standard files found: terminating process.")
        return

    # Open the SSDA903 episodes file
    episodes = open_file(session_folder, episodes_file)
    episodes_columns = [
        "EPISODE_ID",
        "CHILD",
        "DECOM",
        "DEC",
        "PLACE",
        "PLACE_PROVIDER",
        "URN",
        "PL_HOST",
        "LA",
        "YEAR"
        ]
    episodes = episodes[episodes_columns]
    episodes = episodes.rename(columns={"YEAR": "903_YEAR"})

    if "pnw_census" in allowed_datasets and "pnw_census" in config.datasets:
        pnw_join_columns = [
            "Type of provision",
            "Registration type",
            "Primary Registration type",
            "Organisation",
            "Does this placement cost include additional packages?",
            "Does this CYP require a solo placement?",
            "Contribution type",
            "Contribution",
            "Month",
            "Year"
            ]
        # Applied after the join, and to the blank columns, so output headers match either way
        pnw_column_renames = {"Month": "PNW_Month", "Year": "PNW_Year"}
        # Check and process the PNW Census file
        if any(pnw_pattern.search(f) for f in files):
            log.info("Joining PNW Census data with SSDA903 episodes data")
            pnw_census_file = next(f for f in files if pnw_pattern.search(f))
            pnw_census = open_file(session_folder, pnw_census_file)

            # Derive 'snapshot' date used in every table join equal to the last day of the snapshot month
            pnw_census["snapshot_date"] = pd.to_datetime(
                pnw_census[["Year", "Month"]].assign(day=1)
            ) + MonthEnd(0)

            episodes = join_pnw_data(pnw_census, episodes, pnw_join_columns)
            episodes = episodes.rename(columns=pnw_column_renames)
        else:
            log.error("No PNW Census data to join")
            for col in pnw_join_columns:
                episodes[pnw_column_renames.get(col, col)] = None

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_join_columns = [
                "placement_search_foster_total_number",
                "placement_search_supported_accommodation_total_number",
                "placement_search_residential_total_number",
                "placement_type_offers",
                "placement_sourced",
                "Month",
                "Year"
                ]
        # Applied after the join, and to the blank columns, so output headers match either way
        placements_standard_column_renames = {"Month": "placements_standard_Month", "Year": "placements_standard_Year"}
        # Check and process the Placement Standard file
        if any(placements_standard_pattern.search(f) for f in files):
            log.info("Joining Placements Standard data with SSDA903 episodes data")
            placements_standard_file = next(f for f in files if placements_standard_pattern.search(f))
            placements_standard = open_file(session_folder, placements_standard_file)

            episodes = join_placements_standard_data(placements_standard, episodes, placements_standard_join_columns)
            episodes = episodes.rename(columns=placements_standard_column_renames)
        else:
            log.error("No Placements Standard data to join")
            for col in placements_standard_join_columns:
                episodes[placements_standard_column_renames.get(col, col)] = None

    # Export Episodes file
    episodes_dc = DataContainer({"CDM_COMMISSIONING": episodes})
    log.info("Writing joined episodes output to shared folder")
    episodes_dc.export(shared_folder(), "", "csv")


@op(
    out={
        "session_folder": Out(FS),
    }
)
def create_cdm_child_join_session_folder(config: CdmConfig) -> FS:
    log.info("Creating session folder...")
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNamesCDMChildJoins
    )

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    log.info("Opening incoming folder...")
    session_folder = session_folder.opendir(SessionNamesCDMChildJoins.INCOMING_FOLDER)

    ssda903_reports_folder = opendir_location(workspace_folder(), "current/ssda903/CDM")
    pl.move_files_for_sharing(
        ssda903_reports_folder,
        session_folder,
        required_table_id=["header", "episodes", "uasc", "oc2", "deprivation_of_liberty_order"],
        )

    if "cans" in allowed_datasets and "cans" in config.datasets:
        cans_reports_folder = workspace_folder().makedirs("current/cans/ENRICHED", recreate=True)
        pl.move_files_for_sharing(cans_reports_folder, session_folder)

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_reports_folder = opendir_location(workspace_folder(), "current/placements_standard/CDM")
        pl.move_files_for_sharing(placements_standard_reports_folder, session_folder)

    return session_folder


@op(
    ins={
        "session_folder": In(FS),
    },
)
def joins_cdm_child(
    session_folder: FS,
    config: CdmConfig
):
    log.info("Checking necessary files are present...")
    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    # SSDA903 file patterns
    header_pattern = re.compile(r"header")
    episodes_pattern = re.compile(r"episodes")
    uasc_pattern = re.compile(r"uasc")
    oc2_pattern = re.compile(r"oc2")
    dol_pattern = re.compile(r"deprivation_of_liberty_order")

    # CANS file patterns
    child_pattern = re.compile(r"0_5")
    youth_pattern = re.compile(r"6_21")

    # Placements standard file patterns
    placements_standard_pattern = re.compile(r"placements_standard")

    files = session_folder.listdir("/")

    log.info("Removing existing CDM_CHILD file from the shared folder before processing a new one")
    existing_cdm_child_files = shared_folder().listdir("/")
    pl.remove_files("CDM_CHILD", existing_cdm_child_files, shared_folder())
    
    header_file = next((f for f in files if header_pattern.search(f)), None)

    if header_file is None:
        log.error("No SSDA903 header file to open. Exiting run as SSDA903 header file not available")
        return

    ssda903_patterns = [
        episodes_pattern,
        uasc_pattern,
        oc2_pattern,
        dol_pattern,
    ]

    cans_patterns = [
        child_pattern,
        youth_pattern,
    ]

    # If no SSDA903, CANS or Placements Standard files, terminate process
    if not any(
        any(pattern.search(f) for f in files) for pattern in ssda903_patterns
    ) and not any(pattern.search(f) for f in files for pattern in [placements_standard_pattern]
    ) and not any(pattern.search(f) for f in files for pattern in cans_patterns):
        log.error("No SSDA903, CANS or Placements Standard files found: terminating process.")
        return

    # Open the SSDA903 header file
    header = open_file(session_folder, header_file)
    header_columns = ["CHILD", "SEX", "DOB", "ETHNIC", "LA", "YEAR"]
    header = header[header_columns]
    header = header.rename(columns={"YEAR": "903_YEAR"})

    # Check and process each SSDA903 file type
    if any(episodes_pattern.search(f) for f in files):
        log.info("Joining SSDA903 header data with SSDA903 episodes data")
        episodes_file = next(f for f in files if episodes_pattern.search(f))
        episodes = open_file(session_folder, episodes_file)
        header = join_latest_episodes_data(episodes, header)
    else:
        log.error("No 903 episodes data to join with header")
        empty_episodes_cols = ["CIN"]
        for col in empty_episodes_cols:
            header[col] = None

    if any(uasc_pattern.search(f) for f in files):
        log.info("Joining SSDA903 UASC data with SSDA903 header data")
        uasc_file = next(f for f in files if uasc_pattern.search(f))
        uasc = open_file(session_folder, uasc_file)
        header = join_latest_uasc_data(uasc, header)
    else:
        log.error("No 903 uasc data to join")
        empty_uasc_cols = ["DUC"]
        for col in empty_uasc_cols:
            header[col] = None

    if any(oc2_pattern.search(f) for f in files):
        log.info("Joining SSDA903 OC2 data with SSDA903 header data")
        oc2_file = next(f for f in files if oc2_pattern.search(f))
        oc2 = open_file(session_folder, oc2_file)
        header = join_latest_oc2_data(oc2, header)
    else:
        log.error("No 903 oc2 data to join")
        empty_oc2_cols = ["SDQ_SCORE"]
        for col in empty_oc2_cols:
            header[col] = None

    if any(dol_pattern.search(f) for f in files):
        log.info("Joining SSDA903 deprivation of liberty order data with SSDA903 header data")
        dol_file = next(f for f in files if dol_pattern.search(f))
        dol = open_file(session_folder, dol_file)
        header = join_dol_data(dol, header)
    else:
        log.error("No 903 DOL data to join")
        empty_dol_cols = ["DOL"]
        for col in empty_dol_cols:
            header[col] = None

    if "cans" in allowed_datasets and "cans" in config.datasets:
        # Load CANS summary sheet column order, use 6-21 as it has superset of columns
        cans_join_columns = (
            ["Assessment Date", "Assessment type"] 
            + load_summary_sheet_column_order()["6_21"]
            + ["Month", "Year"]
            )
        # Applied after the join, and to the blank columns, so output headers match either way
        cans_column_renames = {"Month": "cans_Month", "Year": "cans_Year"}
        # Check and process CANS files
        if any(pattern.search(f) for pattern in cans_patterns for f in files):
            child_cans = None
            youth_cans = None
            log.info("Joining CANS data with SSDA903 header data")
            if any(child_pattern.search(f) for f in files):
                child_file = next(f for f in files if child_pattern.search(f))
                child_cans = open_file(session_folder, child_file)
            if any(youth_pattern.search(f) for f in files):
                youth_file = next(f for f in files if youth_pattern.search(f))
                youth_cans = open_file(session_folder, youth_file)
                # Align Youth Unique ID with Child Unique ID for merging
                youth_cans["Child Unique ID"] = youth_cans["Youth Unique ID"]

            if child_cans is not None and youth_cans is not None:
                cans_data = pd.concat([child_cans, youth_cans], ignore_index=True)
            else:
                cans_data = child_cans if child_cans is not None else youth_cans

            header = join_latest_cans_data(cans_data, header, cans_join_columns)
            header = header.rename(columns=cans_column_renames)

        else:
            log.error("No CANS data to join")
            for col in cans_join_columns:
                header[cans_column_renames.get(col, col)] = None

    if "placements_standard" in allowed_datasets and "placements_standard" in config.datasets:
        placements_standard_join_columns = [
                "mental_health_diagnosis",
                "open_to_CAMHS",
                "needs_assessment",
                "risk_to_child_self_harm",
                "risk_to_child_criminal_exploitation",
                "risk_to_child_drug_and_alcohol_use",
                "risk_to_child_eating_disorder",
                "risk_to_child_going_missing",
                "risk_to_others_physical_harm",
                "risk_to_others_sexual_harm",
                "risk_to_others_fire_setting",
                "risk_to_others_harm_to_animals",
                "risk_to_others_criminal_exploitation",
                "Month",
                "Year"
                ]
        # Applied after the join, and to the blank columns, so output headers match either way
        placements_standard_column_renames = {"Month": "placements_standard_Month", "Year": "placements_standard_Year"}
        # Check and process the Placements Standard file
        if any(placements_standard_pattern.search(f) for f in files):
            log.info("Joining Placements Standard data with SSDA903 header data")
            placements_standard_file = next(f for f in files if placements_standard_pattern.search(f))
            placements_standard = open_file(session_folder, placements_standard_file)

            header = join_latest_placements_standard_data(placements_standard, header, placements_standard_join_columns)
            header = header.rename(columns=placements_standard_column_renames)
        else:
            log.error("No Placements Standard data to join")
            for col in placements_standard_join_columns:
                header[placements_standard_column_renames.get(col, col)] = None

    # Export header file
    header_dc = DataContainer({"CDM_CHILD": header})
    log.info("Writing joined header output to shared folder")
    header_dc.export(shared_folder(), "", "csv")
