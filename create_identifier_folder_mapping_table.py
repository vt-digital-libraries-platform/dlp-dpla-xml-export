import boto3
import os
import time

# Configuration
TABLE_NAME = "identifier-folder-mapping-for-dpla-xml-export"
REGION = os.getenv("REGION", "us-east-1")

# Mapping data: (identifier_prefix, output_folder_name)
# Order matters for CIDA sub-collections — more specific prefixes listed first
MAPPINGS = [
    ("SQI",       "squires"),
    ("BTR",       "barter"),
    ("CRW",       "crewe"),
    ("TAU_ART",   "taubman-museum"),
    ("MTG",       "montgomery"),
    ("LJC",       "currie"),
    ("NMCST",     "newman-library-map-collection"),
    ("SFDST",     "salem-fire-ems-dept"),
    ("XB17J67J",  "podcast"),
    ("BHSST",     "blacksburg-high-school"),
    ("VTCATALOG", "vt-course-catalog"),
    ("LDGST",     "lois-davidson-gottlieb-collection"),
    ("VTEC",      "vt-insect-collection"),
    ("EGG",       "egg"),
    ("P6",        "horse-teeth-clacker"),
    ("REY",       "reynolds"),
    ("VA_AM",     "va-agr-mech-college-catalog"),
    ("VTGRAD",    "vtgrad-catalog"),
    ("ITEM",      "item"),
    ("699",       "podcast"),
    ("PRADER",    "prader-willi"),
    ("DH80",      "dh80"),
    ("CIDA_ARC",  "christiansburg-institute-digital-archive-rollins-collection"),
    ("CIDA_CPC",  "christiansburg-institute-digital-archive-christiansburg-industrial-institute-printing-collection"),
    ("CIDA_ELP",  "christiansburg-institute-digital-archive-edgar-long-papers"),
    ("CIDA_EYC",  "christiansburg-institute-digital-archive-evelyn-young-collection"),
    ("CIDA_GHC",  "christiansburg-institute-digital-archive-gary-harkrader-collection"),
    ("CIDA_GSC",  "christiansburg-institute-digital-archive-gladys-sokolow-collection"),
    ("CIDA_TSC",  "christiansburg-institute-digital-archive-tillman-sease-collection"),
    ("CIDA_WSC",  "christiansburg-institute-digital-archive-william-smith-collection"),
    ("CIDA",      "christiansburg-institute-digital-archive"),
    ("FCHS",      "floyd-county-historical-society"),
    ("LD5655",    "tin-horn"),
    ("WSMITH",    "wsmithclass"),
    ("BCVST",     "biddle-james-collection"),
    ("CBCST",     "charlie-brouwer-collection"),
    ("CBC",       "charlie-brouwer-collection"),   # cbc006001-003 don't start with cbcst
    ("COST",      "costume"),                        # Historic Costume and Textile
    ("vtgc",      "vt-geosciences-museum"),          # Museum of Geosciences
    ("campus",    "blacksburg-campus-photographs"),  # Blacksburg Campus Photographs
    ("Ms1992_020", "silas-stepp-letters"),           # Silas H. Stepp Letters
    ("Ms2020-004", "hokies-at-home-covid19"),         # Hokies @ Home: COVID-19 (held back in .gitignore)
    # International Archive of Women in Architecture (IAWA). Not sent to DPLA; all held back in .gitignore.
    # Folder = collection title without dates/Ms number. Added 2026-11-17.
    ("Ms1992_028",  "melita-rodeck-architectural-collection"),
    ("Ms2013_090",  "marie-louise-laleyan-architectural-collection"),
    ("Ms2013_088",  "margaret-peggy-cochrane-architectural-collection"),
    ("Ms1990_057",  "olive-chadeayne-architectural-collection"),
    ("Ms2004_004",  "l-jane-hastings-architectural-papers"),
    ("Ms2005_002",  "paula-treder-architectural-collection"),
    ("Ms2013_023",  "dorothee-stelzer-king-architectural-collection"),
    ("Ms1994_016",  "martha-j-crawford-design-papers"),
    ("Ms1998_022",  "jean-linden-young-papers"),
    ("Ms2007_009",  "e-maria-roth-architectural-collection"),
    ("Ms1990_025",  "lorraine-rudoff-architectural-collection"),
    ("Ms1988_017",  "alberta-pfeiffer-architectural-collection"),
    ("Ms1988_005",  "liane-zimbler-architectural-collection"),   # collection record says Ms1998_005 (typo)
    ("Ms1990_007",  "elsa-leviseur-architectural-collection"),
    ("Ms2008_089",  "dorothy-alexander-architectural-collection"),
    ("Ms2001_026",  "vera-jansone-drawings"),
    ("Ms1991_025",  "milka-t-bliznakov-papers-and-architectural-drawings"),
    # Ms2016-012: item identifiers are just "BoxN_FolderN_..." (no collection number). Fix identifiers if possible.
    ("Box1_Folder", "womens-development-corporation-records"),
    ("Box2_Folder", "womens-development-corporation-records"),
    ("Box3_Folder", "womens-development-corporation-records"),
    # Older IAWA collections: one folder per collection (per-box folders merged 2026-11-18)
    ("Ms1995_007", "m-rosaria-piomelli-architectural-papers"),
    ("Ms2007_007", "marcia-feuerstein-architectural-collection"),
    ("Ms2002_004", "a-jane-duncombe-architectural-collection"),
    ("Ms2003_015", "lilia-sofer-skala-student-portfolio"),
    ("Ms2013_059", "martha-bil-manevich-architectural-collection"),
    ("AERST",     "newman-lib-aerial-collection"),
    ("CVM",       "va-md-vet-med"),
    # MS collections: each identifier maps to itself as the folder name
    # Ms1988
    ("Ms1988_005_B003_001_Scrapbook_Ms",                                        "Ms1988_005_B003_001_Scrapbook_Ms"),
    ("Ms1988_017_Pfeiffer_Ms1988_017_Folder1",                                  "Ms1988_017_Pfeiffer_Ms1988_017_Folder1"),
    ("Ms1988_017_Pfeiffer_Ms1988_017_Folder2",                                  "Ms1988_017_Pfeiffer_Ms1988_017_Folder2"),
    ("Ms1988_017_Pfeiffer_Ms1988_017_Folder3",                                  "Ms1988_017_Pfeiffer_Ms1988_017_Folder3"),
    ("Ms1988_017_Pfeiffer",                                                     "Ms1988_017_Pfeiffer"),
    # Ms1990
    ("Ms1990_007_Leviseur",                                                     "Ms1990_007_Leviseur"),
    ("Ms1990_016_Torre",                                                        "Ms1990_016_Torre"),
    ("Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder1",               "Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder1"),
    ("Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder2",               "Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder2"),
    ("Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder3",               "Ms1990_025_Rudoff_Ms1990_025_Box1_Ms1990_025_Box1_Folder3"),
    ("Ms1990_025_Rudoff_Ms1990_025_Box1",                                       "Ms1990_025_Rudoff_Ms1990_025_Box1"),
    ("Ms1990_025_Rudoff_Ms1990_025_Folder1",                                    "Ms1990_025_Rudoff_Ms1990_025_Folder1"),
    ("Ms1990_025_Rudoff_Ms1990_025_Folder2",                                    "Ms1990_025_Rudoff_Ms1990_025_Folder2"),
    ("Ms1990_025_Rudoff",                                                       "Ms1990_025_Rudoff"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Box1",                                    "Ms1990_057_Chadeayne_Ms1990_057_Box1"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Box2",                                    "Ms1990_057_Chadeayne_Ms1990_057_Box2"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder10",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder10"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder11",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder11"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder12",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder12"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder13",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder13"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder14",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder14"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder15",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder15"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder16",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder16"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder17",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder17"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder18",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder18"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder19",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder19"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder20",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder20"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder21",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder21"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder22",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder22"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder23",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder23"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder24",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder24"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder25",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder25"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder26",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder26"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder27",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder27"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder28",                                "Ms1990_057_Chadeayne_Ms1990_057_Folder28"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder2",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder2"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder3",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder3"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder4",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder4"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder5",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder5"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder6",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder6"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder7",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder7"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder8",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder8"),
    ("Ms1990_057_Chadeayne_Ms1990_057_Folder9",                                 "Ms1990_057_Chadeayne_Ms1990_057_Folder9"),
    ("Ms1990_057_Chadeayne",                                                    "Ms1990_057_Chadeayne"),
    # Ms1991
    ("Ms1991_025_Bliznakov",                                                    "Ms1991_025_Bliznakov"),
    ("Ms1991_046_Wilson",                                                       "Ms1991_046_Wilson"),
    # Ms1992
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder1",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder1"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder10",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder10"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder12",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder12"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder13",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder13"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder14",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder14"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder15",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder15"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder21",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder21"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder23",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder23"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder24",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder24"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder25",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder25"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder26",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder26"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder27",                "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder27"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder2",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder2"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder3",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder3"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder4",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder4"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder6",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder6"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder7",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder7"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder8",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder8"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder9",                 "Ms1992_028_Rodeck_Ms1992_028_Box1_Ms1992_028_B1_Folder9"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box1",                                       "Ms1992_028_Rodeck_Ms1992_028_Box1"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder1",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder1"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder2",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder2"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder3",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder3"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder4",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder4"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder5",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder5"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder6",                 "Ms1992_028_Rodeck_Ms1992_028_Box2_Ms1992_028_B2_Folder6"),
    ("Ms1992_028_Rodeck_Ms1992_028_Box2",                                       "Ms1992_028_Rodeck_Ms1992_028_Box2"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder1",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder1"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder10",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder10"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder11",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder11"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder12",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder12"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder13",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder13"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder14",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder14"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder15",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder15"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder16",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder16"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder17",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder17"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder18",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder18"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder19",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder19"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder20",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder20"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder21",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder21"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder22",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder22"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder23",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder23"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder24",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder24"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder25",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder25"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder26",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder26"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder27",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder27"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder28",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder28"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder29",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder29"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder30",                                   "Ms1992_028_Rodeck_Ms1992_028_Folder30"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder2",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder2"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder3",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder3"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder4",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder4"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder5",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder5"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder6",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder6"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder7",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder7"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder8",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder8"),
    ("Ms1992_028_Rodeck_Ms1992_028_Folder9",                                    "Ms1992_028_Rodeck_Ms1992_028_Folder9"),
    ("Ms1992_028_Rodeck_Ms1992_028_RolledDrawings",                             "Ms1992_028_Rodeck_Ms1992_028_RolledDrawings"),
    ("Ms1992_028_Rodeck",                                                       "Ms1992_028_Rodeck"),
    # Ms1994
    ("Ms1994_016_Crawford_Ms1994_016_Box1_Ms1994_016_B001_Folder1",             "Ms1994_016_Crawford_Ms1994_016_Box1_Ms1994_016_B001_Folder1"),
    ("Ms1994_016_Crawford_Ms1994_016_Box1",                                     "Ms1994_016_Crawford_Ms1994_016_Box1"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder1",                                  "Ms1994_016_Crawford_Ms1994_016_Folder1"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder10",                                 "Ms1994_016_Crawford_Ms1994_016_Folder10"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder11",                                 "Ms1994_016_Crawford_Ms1994_016_Folder11"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder2",                                  "Ms1994_016_Crawford_Ms1994_016_Folder2"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder3",                                  "Ms1994_016_Crawford_Ms1994_016_Folder3"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder4",                                  "Ms1994_016_Crawford_Ms1994_016_Folder4"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder5",                                  "Ms1994_016_Crawford_Ms1994_016_Folder5"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder6",                                  "Ms1994_016_Crawford_Ms1994_016_Folder6"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder7",                                  "Ms1994_016_Crawford_Ms1994_016_Folder7"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder8",                                  "Ms1994_016_Crawford_Ms1994_016_Folder8"),
    ("Ms1994_016_Crawford_Ms1994_016_Folder9",                                  "Ms1994_016_Crawford_Ms1994_016_Folder9"),
    ("Ms1994_016_Crawford",                                                     "Ms1994_016_Crawford"),
    # Ms1995
    ("Ms1995-027",                                                              "herbert-e-valentine-scrapbook"),  # renamed 2026-11-18
    ("Ms1995_007_B001",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_B001", changed 2026-11-18
    ("Ms1995_007_B003",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_B003", changed 2026-11-18
    ("Ms1995_007_F001",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_F001", changed 2026-11-18
    ("Ms1995_007_F002",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_F002", changed 2026-11-18
    ("Ms1995_007_F003",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_F003", changed 2026-11-18
    ("Ms1995_007_F004",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_F004", changed 2026-11-18
    ("Ms1995_007_F005",                                                         "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_F005", changed 2026-11-18
    ("Ms1995_007_Piomelli",                                                     "m-rosaria-piomelli-architectural-papers"),  # was "Ms1995_007_Piomelli", changed 2026-11-18
    # Ms1997
    ("Ms1997_003_Gottlieb_Box2_Folder1",                                        "Ms1997_003_Gottlieb_Box2_Folder1"),
    ("Ms1997_003_Gottlieb_Box2_Folder10",                                       "Ms1997_003_Gottlieb_Box2_Folder10"),
    ("Ms1997_003_Gottlieb_Box2_Folder2",                                        "Ms1997_003_Gottlieb_Box2_Folder2"),
    ("Ms1997_003_Gottlieb_Box2_Folder3",                                        "Ms1997_003_Gottlieb_Box2_Folder3"),
    ("Ms1997_003_Gottlieb_Box2_Folder4",                                        "Ms1997_003_Gottlieb_Box2_Folder4"),
    ("Ms1997_003_Gottlieb_Box2_Folder5",                                        "Ms1997_003_Gottlieb_Box2_Folder5"),
    ("Ms1997_003_Gottlieb_Box2_Folder6",                                        "Ms1997_003_Gottlieb_Box2_Folder6"),
    ("Ms1997_003_Gottlieb_Box2_Folder7",                                        "Ms1997_003_Gottlieb_Box2_Folder7"),
    ("Ms1997_003_Gottlieb_Box2_Folder8",                                        "Ms1997_003_Gottlieb_Box2_Folder8"),
    ("Ms1997_003_Gottlieb_Box2_Folder9",                                        "Ms1997_003_Gottlieb_Box2_Folder9"),
    ("Ms1997_003_Gottlieb_Box2",                                                "Ms1997_003_Gottlieb_Box2"),
    ("Ms1997_003_Gottlieb_Box3_Folder10",                                       "Ms1997_003_Gottlieb_Box3_Folder10"),
    ("Ms1997_003_Gottlieb_Box3_Folder11",                                       "Ms1997_003_Gottlieb_Box3_Folder11"),
    ("Ms1997_003_Gottlieb_Box3_Folder9",                                        "Ms1997_003_Gottlieb_Box3_Folder9"),
    ("Ms1997_003_Gottlieb_Box3",                                                "Ms1997_003_Gottlieb_Box3"),
    ("Ms1997_003_Gottlieb_Box4_Folder4",                                        "Ms1997_003_Gottlieb_Box4_Folder4"),
    ("Ms1997_003_Gottlieb_Box4_Folder9",                                        "Ms1997_003_Gottlieb_Box4_Folder9"),
    ("Ms1997_003_Gottlieb_Box4",                                                "Ms1997_003_Gottlieb_Box4"),
    ("Ms1997_003_Gottlieb_Box5_Folder17",                                       "Ms1997_003_Gottlieb_Box5_Folder17"),
    ("Ms1997_003_Gottlieb_Box5",                                                "Ms1997_003_Gottlieb_Box5"),
    ("Ms1997_003_Gottlieb_Box6_Folder1",                                        "Ms1997_003_Gottlieb_Box6_Folder1"),
    ("Ms1997_003_Gottlieb_Box6",                                                "Ms1997_003_Gottlieb_Box6"),
    ("Ms1997_003_Gottlieb_Box7_Folder1",                                        "Ms1997_003_Gottlieb_Box7_Folder1"),
    ("Ms1997_003_Gottlieb_Box7",                                                "Ms1997_003_Gottlieb_Box7"),
    ("Ms1997_003_Gottlieb_Box8_Folder1",                                        "Ms1997_003_Gottlieb_Box8_Folder1"),
    ("Ms1997_003_Gottlieb_Box8_Folder2",                                        "Ms1997_003_Gottlieb_Box8_Folder2"),
    ("Ms1997_003_Gottlieb_Box8_Folder3",                                        "Ms1997_003_Gottlieb_Box8_Folder3"),
    ("Ms1997_003_Gottlieb_Box8_Folder4",                                        "Ms1997_003_Gottlieb_Box8_Folder4"),
    ("Ms1997_003_Gottlieb_Box8_Folder5",                                        "Ms1997_003_Gottlieb_Box8_Folder5"),
    ("Ms1997_003_Gottlieb_Box8_Folder6",                                        "Ms1997_003_Gottlieb_Box8_Folder6"),
    ("Ms1997_003_Gottlieb_Box8_Folder7",                                        "Ms1997_003_Gottlieb_Box8_Folder7"),
    ("Ms1997_003_Gottlieb_Box8_Folder8",                                        "Ms1997_003_Gottlieb_Box8_Folder8"),
    ("Ms1997_003_Gottlieb_Box8_Folder9",                                        "Ms1997_003_Gottlieb_Box8_Folder9"),
    ("Ms1997_003_Gottlieb_Box8",                                                "Ms1997_003_Gottlieb_Box8"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder1",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder1"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder10",                           "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder10"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder11",                           "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder11"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder12",                           "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder12"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder13",                           "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder13"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder2",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder2"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder3",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder3"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder4",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder4"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder5",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder5"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder6",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder6"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder7",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder7"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder8",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder8"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder9",                            "Ms1997_003_Gottlieb_MapCap13_Drawer3_Folder9"),
    ("Ms1997_003_Gottlieb_MapCap13_Drawer3",                                    "Ms1997_003_Gottlieb_MapCap13_Drawer3"),
    ("Ms1997_003_Gottlieb_MapCap13",                                            "Ms1997_003_Gottlieb_MapCap13"),
    ("Ms1997_003_Gottlieb",                                                     "Ms1997_003_Gottlieb"),
    ("Ms1997_006_Rupp",                                                         "Ms1997_006_Rupp"),
    # Ms1998
    ("Ms1998_005_Box1",                                                         "Ms1998_005_Box1"),
    ("Ms1998_005_Box2",                                                         "Ms1998_005_Box2"),
    ("Ms1998_005_Box3",                                                         "Ms1998_005_Box3"),
    ("Ms1998_005_Box4",                                                         "Ms1998_005_Box4"),
    ("Ms1998_005_Folder1",                                                      "Ms1998_005_Folder1"),
    ("Ms1998_005",                                                              "Ms1998_005"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder1",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder1"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder10",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder10"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder11",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder11"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder12",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder12"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder13",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder13"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder14",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder14"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder15",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder15"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder16",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder16"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder17",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder17"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder18",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder18"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder19",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder19"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder20",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder20"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder21",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder21"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder22",                 "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder22"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder2",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder2"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder3",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder3"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder4",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder4"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder5",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder5"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder6",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder6"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder7",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder7"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder8",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder8"),
    ("Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder9",                  "Ms1998_022_Young_Ms1998_022_Box1_Ms1998_022_B1_Folder9"),
    ("Ms1998_022_Young_Ms1998_022_Box1",                                        "Ms1998_022_Young_Ms1998_022_Box1"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder1",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder1"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder10",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder10"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder11",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder11"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder12",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder12"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder13",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder13"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder14",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder14"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder15",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder15"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder16",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder16"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder17",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder17"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder18",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder18"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder19",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder19"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder20",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder20"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder21",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder21"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder22",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder22"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder23",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder23"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder24",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder24"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder25",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder25"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder26",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder26"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder27",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder27"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder28",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder28"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder29",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder29"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder30",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder30"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder31",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder31"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder32",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder32"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder33",                 "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder33"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder2",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder2"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder3",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder3"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder4",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder4"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder5",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder5"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder6",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder6"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder7",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder7"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder8",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder8"),
    ("Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder9",                  "Ms1998_022_Young_Ms1998_022_Box2_Ms1998_022_B2_Folder9"),
    ("Ms1998_022_Young_Ms1998_022_Box2",                                        "Ms1998_022_Young_Ms1998_022_Box2"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder1",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder1"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder10",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder10"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder11",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder11"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder12",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder12"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder13",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder13"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder14",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder14"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder15",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder15"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder16",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder16"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder17",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder17"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder18",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder18"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder19",                 "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder19"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder2",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder2"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder3",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder3"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder4",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder4"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder5",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder5"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder6",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder6"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder7",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder7"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder8",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder8"),
    ("Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder9",                  "Ms1998_022_Young_Ms1998_022_Box3_Ms1998_022_B3_Folder9"),
    ("Ms1998_022_Young_Ms1998_022_Box3",                                        "Ms1998_022_Young_Ms1998_022_Box3"),
    ("Ms1998_022_Young_Ms1998_022_Box4",                                        "Ms1998_022_Young_Ms1998_022_Box4"),
    ("Ms1998_022_Young",                                                        "Ms1998_022_Young"),
    # Ms2001
    ("Ms2001_026_Jansone",                                                      "Ms2001_026_Jansone"),
    # Ms2002
    ("Ms2002_004_Duncombe",                                                     "a-jane-duncombe-architectural-collection"),  # was "Ms2002_004_Duncombe", changed 2026-11-18
    ("Ms2002_004_F001",                                                         "a-jane-duncombe-architectural-collection"),  # was "Ms2002_004_F001", changed 2026-11-18
    ("Ms2002_004_F002",                                                         "a-jane-duncombe-architectural-collection"),  # was "Ms2002_004_F002", changed 2026-11-18
    ("Ms2002_004_F003",                                                         "a-jane-duncombe-architectural-collection"),  # was "Ms2002_004_F003", changed 2026-11-18
    ("Ms2002_004_F004",                                                         "a-jane-duncombe-architectural-collection"),  # was "Ms2002_004_F004", changed 2026-11-18
    # Ms2003
    ("Ms2003_015_F001",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F001", changed 2026-11-18
    ("Ms2003_015_F002",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F002", changed 2026-11-18
    ("Ms2003_015_F003",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F003", changed 2026-11-18
    ("Ms2003_015_F004",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F004", changed 2026-11-18
    ("Ms2003_015_F005",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F005", changed 2026-11-18
    ("Ms2003_015_F006",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F006", changed 2026-11-18
    ("Ms2003_015_F007",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F007", changed 2026-11-18
    ("Ms2003_015_F008",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F008", changed 2026-11-18
    ("Ms2003_015_F009",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F009", changed 2026-11-18
    ("Ms2003_015_F010",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F010", changed 2026-11-18
    ("Ms2003_015_F011",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F011", changed 2026-11-18
    ("Ms2003_015_F012",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F012", changed 2026-11-18
    ("Ms2003_015_F013",                                                         "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_F013", changed 2026-11-18
    ("Ms2003_015_Skala",                                                        "lilia-sofer-skala-student-portfolio"),  # was "Ms2003_015_Skala", changed 2026-11-18
    ("Ms2003_018_Pettersen",                                                    "Ms2003_018_Pettersen"),
    # Ms2004
    ("Ms2004_004_Hastings",                                                     "Ms2004_004_Hastings"),
    # Ms2005
    ("Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder1",                 "Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder1"),
    ("Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder2",                 "Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder2"),
    ("Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder5",                 "Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder5"),
    ("Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder6",                 "Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder6"),
    ("Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder7",                 "Ms2005_002_Treder_Ms2005_002_Box1_Ms2005_002_B1_Folder7"),
    ("Ms2005_002_Treder_Ms2005_002_Box1",                                       "Ms2005_002_Treder_Ms2005_002_Box1"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder1",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder1"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder10",                "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder10"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder11",                "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder11"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder14",                "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder14"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder2",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder2"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder3",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder3"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder4",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder4"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder5",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder5"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder7",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder7"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder8",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder8"),
    ("Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder9",                 "Ms2005_002_Treder_Ms2005_002_Box2_Ms2005_002_B2_Folder9"),
    ("Ms2005_002_Treder_Ms2005_002_Box2",                                       "Ms2005_002_Treder_Ms2005_002_Box2"),
    ("Ms2005_002_Treder_Ms2005_002_Folder1",                                    "Ms2005_002_Treder_Ms2005_002_Folder1"),
    ("Ms2005_002_Treder_Ms2005_002_Folder2",                                    "Ms2005_002_Treder_Ms2005_002_Folder2"),
    ("Ms2005_002_Treder_Ms2005_002_Folder3",                                    "Ms2005_002_Treder_Ms2005_002_Folder3"),
    ("Ms2005_002_Treder_Ms2005_002_Folder4",                                    "Ms2005_002_Treder_Ms2005_002_Folder4"),
    ("Ms2005_002_Treder",                                                       "Ms2005_002_Treder"),
    # Ms2006
    ("Ms2006_010_Oneill",                                                       "Ms2006_010_Oneill"),
    # Ms2007
    ("Ms2007_007_B001",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_B001", changed 2026-11-18
    ("Ms2007_007_B002",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_B002", changed 2026-11-18
    ("Ms2007_007_B003",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_B003", changed 2026-11-18
    ("Ms2007_007_F001",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F001", changed 2026-11-18
    ("Ms2007_007_F002",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F002", changed 2026-11-18
    ("Ms2007_007_F003",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F003", changed 2026-11-18
    ("Ms2007_007_F004",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F004", changed 2026-11-18
    ("Ms2007_007_F005",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F005", changed 2026-11-18
    ("Ms2007_007_F006",                                                         "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_F006", changed 2026-11-18
    ("Ms2007_007_Feuerstein",                                                   "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_Feuerstein", changed 2026-11-18
    ("Ms2007_007_Johnson",                                                      "marcia-feuerstein-architectural-collection"),  # was "Ms2007_007_Johnson", changed 2026-11-18
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder1",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder1"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder10",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder10"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder11",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder11"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder12",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder12"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder13",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder13"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder14",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder14"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder15",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder15"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder16",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder16"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder17",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder17"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder18",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder18"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder19",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder19"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder20",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder20"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder21",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder21"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder22",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder22"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder23",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder23"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder24",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder24"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder27",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder27"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder28",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder28"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder29",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder29"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder30",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder30"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder31",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder31"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder32",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder32"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder33",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder33"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder34",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder34"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder35",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder35"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder36",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder36"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder37",                     "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder37"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder2",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder2"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder3",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder3"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder4",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder4"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder5",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder5"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder6",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder6"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder7",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder7"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder8",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder8"),
    ("Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder9",                      "Ms2007_009_Roth_Ms2007_009_Box1_Ms2007_009_Folder9"),
    ("Ms2007_009_Roth_Ms2007_009_Box1",                                         "Ms2007_009_Roth_Ms2007_009_Box1"),
    ("Ms2007_009_Roth_Ms2007_009_Box2",                                         "Ms2007_009_Roth_Ms2007_009_Box2"),
    ("Ms2007_009_Roth_Ms2007_009_Folder1",                                      "Ms2007_009_Roth_Ms2007_009_Folder1"),
    ("Ms2007_009_Roth_Ms2007_009_Folder10",                                     "Ms2007_009_Roth_Ms2007_009_Folder10"),
    ("Ms2007_009_Roth_Ms2007_009_Folder11",                                     "Ms2007_009_Roth_Ms2007_009_Folder11"),
    ("Ms2007_009_Roth_Ms2007_009_Folder12",                                     "Ms2007_009_Roth_Ms2007_009_Folder12"),
    ("Ms2007_009_Roth_Ms2007_009_Folder13",                                     "Ms2007_009_Roth_Ms2007_009_Folder13"),
    ("Ms2007_009_Roth_Ms2007_009_Folder14",                                     "Ms2007_009_Roth_Ms2007_009_Folder14"),
    ("Ms2007_009_Roth_Ms2007_009_Folder15",                                     "Ms2007_009_Roth_Ms2007_009_Folder15"),
    ("Ms2007_009_Roth_Ms2007_009_Folder16",                                     "Ms2007_009_Roth_Ms2007_009_Folder16"),
    ("Ms2007_009_Roth_Ms2007_009_Folder17",                                     "Ms2007_009_Roth_Ms2007_009_Folder17"),
    ("Ms2007_009_Roth_Ms2007_009_Folder18",                                     "Ms2007_009_Roth_Ms2007_009_Folder18"),
    ("Ms2007_009_Roth_Ms2007_009_Folder2",                                      "Ms2007_009_Roth_Ms2007_009_Folder2"),
    ("Ms2007_009_Roth_Ms2007_009_Folder3",                                      "Ms2007_009_Roth_Ms2007_009_Folder3"),
    ("Ms2007_009_Roth_Ms2007_009_Folder4",                                      "Ms2007_009_Roth_Ms2007_009_Folder4"),
    ("Ms2007_009_Roth_Ms2007_009_Folder6",                                      "Ms2007_009_Roth_Ms2007_009_Folder6"),
    ("Ms2007_009_Roth_Ms2007_009_Folder7",                                      "Ms2007_009_Roth_Ms2007_009_Folder7"),
    ("Ms2007_009_Roth_Ms2007_009_Folder8",                                      "Ms2007_009_Roth_Ms2007_009_Folder8"),
    ("Ms2007_009_Roth_Ms2007_009_Folder9",                                      "Ms2007_009_Roth_Ms2007_009_Folder9"),
    ("Ms2007_009_Roth",                                                         "Ms2007_009_Roth"),
    # Ms2008
    ("Ms2008-020",                                                              "Ms2008-020"),
    ("Ms2008_089_Alexander_Ms2008_089_Box1",                                    "Ms2008_089_Alexander_Ms2008_089_Box1"),
    ("Ms2008_089_Alexander_Ms2008_089_Box2",                                    "Ms2008_089_Alexander_Ms2008_089_Box2"),
    ("Ms2008_089_Alexander_Ms2008_089_Box3",                                    "Ms2008_089_Alexander_Ms2008_089_Box3"),
    ("Ms2008_089_Alexander",                                                    "Ms2008_089_Alexander"),
    # Ms2013
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder1",                   "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder1"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder2",                   "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder2"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder25",                  "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder25"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder26",                  "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder26"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder27",                  "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder27"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder28",                  "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder28"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder29",                  "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder29"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder4",                   "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder4"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder5",                   "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder5"),
    ("Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder7",                   "Ms2013_023_King_Ms2013_023_Box1_Ms2013_023_B1_Folder7"),
    ("Ms2013_023_King_Ms2013_023_Box1",                                         "Ms2013_023_King_Ms2013_023_Box1"),
    ("Ms2013_023_King_Ms2013_023_Folder1",                                      "Ms2013_023_King_Ms2013_023_Folder1"),
    ("Ms2013_023_King_Ms2013_023_Folder2",                                      "Ms2013_023_King_Ms2013_023_Folder2"),
    ("Ms2013_023_King_Ms2013_023_Folder3",                                      "Ms2013_023_King_Ms2013_023_Folder3"),
    ("Ms2013_023_King_Ms2013_023_Folder4",                                      "Ms2013_023_King_Ms2013_023_Folder4"),
    ("Ms2013_023_King_Ms2013_023_Folder5",                                      "Ms2013_023_King_Ms2013_023_Folder5"),
    ("Ms2013_023_King_Ms2013_023_Folder6",                                      "Ms2013_023_King_Ms2013_023_Folder6"),
    ("Ms2013_023_King",                                                         "Ms2013_023_King"),
    ("Ms2013_059_B001",                                                         "martha-bil-manevich-architectural-collection"),  # was "Ms2013_059_B001", changed 2026-11-18
    ("Ms2013_059_F002",                                                         "martha-bil-manevich-architectural-collection"),  # was "Ms2013_059_F002", changed 2026-11-18
    ("Ms2013_059_F003",                                                         "martha-bil-manevich-architectural-collection"),  # was "Ms2013_059_F003", changed 2026-11-18
    ("Ms2013_059_Manevich",                                                     "martha-bil-manevich-architectural-collection"),  # was "Ms2013_059_Manevich", changed 2026-11-18
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder1",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder1"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder2",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder2"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder3",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder3"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder5",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder5"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder6",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder6"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder7",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder7"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder8",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder8"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder9",               "Ms2013_088_Cochrane_Ms2013_088_Box1_Ms2013_088_B1_Folder9"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box1",                                     "Ms2013_088_Cochrane_Ms2013_088_Box1"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box10",                                    "Ms2013_088_Cochrane_Ms2013_088_Box10"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box11",                                    "Ms2013_088_Cochrane_Ms2013_088_Box11"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box12",                                    "Ms2013_088_Cochrane_Ms2013_088_Box12"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box2",                                     "Ms2013_088_Cochrane_Ms2013_088_Box2"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box3",                                     "Ms2013_088_Cochrane_Ms2013_088_Box3"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box4",                                     "Ms2013_088_Cochrane_Ms2013_088_Box4"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box5",                                     "Ms2013_088_Cochrane_Ms2013_088_Box5"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box6",                                     "Ms2013_088_Cochrane_Ms2013_088_Box6"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box7",                                     "Ms2013_088_Cochrane_Ms2013_088_Box7"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box8",                                     "Ms2013_088_Cochrane_Ms2013_088_Box8"),
    ("Ms2013_088_Cochrane_Ms2013_088_Box9",                                     "Ms2013_088_Cochrane_Ms2013_088_Box9"),
    ("Ms2013_088_Cochrane",                                                     "Ms2013_088_Cochrane"),
    ("Ms2013_090_Laleyan",                                                      "Ms2013_090_Laleyan"),
    # Ms2016
    ("Ms2016_012_Womens_Development_Corp",                                      "Ms2016_012_Womens_Development_Corp"),
    # Ms2021
    ("Ms2021-048",                                                              "rick-boucher-papers"),  # renamed 2026-11-18
    # Ms2024
    ("Ms2024-054",                                                              "roanoke-appalachian-trail-club-records"),  # renamed 2026-11-18
    ("Ms2024-105",                                                              "Ms2024-105"),
]

def create_table(dynamodb):
    print(f"Creating table '{TABLE_NAME}'...")
    table = dynamodb.create_table(
        TableName=TABLE_NAME,
        KeySchema=[
            {"AttributeName": "identifier", "KeyType": "HASH"}
        ],
        AttributeDefinitions=[
            {"AttributeName": "identifier", "AttributeType": "S"}
        ],
        BillingMode="PAY_PER_REQUEST"
    )
    print(f"Waiting for table to become active...")
    table.wait_until_exists()
    print(f"Table '{TABLE_NAME}' is active.")
    return table


def populate_table(table):
    print(f"Populating table with {len(MAPPINGS)} mappings...")
    with table.batch_writer() as batch:
        for identifier, output_folder_name in MAPPINGS:
            batch.put_item(Item={
                "identifier": identifier,
                "output_folder_name": output_folder_name
            })
    print("Done.")


def main():
    aws_profile = os.getenv("AWS_PROFILE")
    if aws_profile:
        print(f"Using AWS profile: {aws_profile}")
    else:
        print("WARNING: AWS_PROFILE not set, using default profile")
    session = boto3.Session(profile_name=aws_profile, region_name=REGION)
    dynamodb = session.resource("dynamodb")

    # Check if table already exists
    existing_tables = [t.name for t in dynamodb.tables.all()]
    if TABLE_NAME in existing_tables:
        print(f"Table '{TABLE_NAME}' already exists. Loading existing table.")
        table = dynamodb.Table(TABLE_NAME)
    else:
        table = create_table(dynamodb)

    populate_table(table)
    print(f"\nAll {len(MAPPINGS)} identifier prefix mappings loaded into '{TABLE_NAME}'.")


if __name__ == "__main__":
    main()
