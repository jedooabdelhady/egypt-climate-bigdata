"""
Station metadata for the 23 NOAA GHCN-Daily stations located in Egypt.

Governorate and climate-region labels are assigned manually from the official
station names and coordinates published in `ghcnd-stations.txt`.  This table is
the small "dimension" table that Phase 2 joins against the large daily
observation "fact" table.
"""

# station_id -> (official_name, governorate, climate_region)
STATION_META = {
    "EG000062306": ("MERSA MATRUH",               "Matrouh",      "North Coast"),
    "EG000062414": ("ASWAN",                      "Aswan",        "Upper Nile Valley"),
    "EG000062417": ("SIWA",                       "Matrouh",      "Western Desert Oasis"),
    "EG000062432": ("DAKHLA",                     "New Valley",   "Western Desert Oasis"),
    "EG000062463": ("HURGHADA",                   "Red Sea",      "Red Sea Coast"),
    "EG000624200": ("BAHARIYA",                   "Giza",         "Western Desert Oasis"),
    "EGE00147724": ("SALLOUM",                    "Matrouh",      "North Coast"),
    "EGE00147726": ("PORT SAID",                  "Port Said",    "North Coast"),
    "EGE00147727": ("CAIRO ABBASSIA",             "Cairo",        "Greater Cairo / Delta"),
    "EGE00147728": ("CAIRO EZBEKIYA",             "Cairo",        "Greater Cairo / Delta"),
    "EGE00147729": ("GIZA",                       "Giza",         "Greater Cairo / Delta"),
    "EGE00147730": ("HELWAN (CAIRO)",             "Cairo",        "Greater Cairo / Delta"),
    "EGE00147732": ("ISMAILIA",                   "Ismailia",     "Suez Canal"),
    "EGE00147733": ("EL SUEZ",                    "Suez",         "Suez Canal"),
    "EGM00062305": ("SALLUM PLATEAU",             "Matrouh",      "North Coast"),
    "EGM00062318": ("ALEXANDRIA INTL",            "Alexandria",   "North Coast"),
    "EGM00062337": ("EL ARISH INTL",              "North Sinai",  "Sinai"),
    "EGM00062378": ("HELWAN",                     "Cairo",        "Greater Cairo / Delta"),
    "EGM00062387": ("MINYA",                      "Minya",        "Middle Nile Valley"),
    "EGM00062403": ("SOUTH VALLEY UNIVERSITY",    "Qena",         "Upper Nile Valley"),
    "EGM00062423": ("FARAFRA",                    "New Valley",   "Western Desert Oasis"),
    "EGM00062435": ("KHARGA",                     "New Valley",   "Western Desert Oasis"),
    "EGM00062476": ("SHALATIN",                   "Red Sea",      "Red Sea Coast"),
}

STATION_IDS = sorted(STATION_META)

# NOAA GHCN-Daily, "access" (per-station CSV) endpoint.
NOAA_ACCESS_URL = (
    "https://www.ncei.noaa.gov/data/"
    "global-historical-climatology-network-daily/access/{station_id}.csv"
)
NOAA_STATIONS_TXT = "https://www.ncei.noaa.gov/pub/data/ghcn/daily/ghcnd-stations.txt"
NOAA_LANDING_PAGE = (
    "https://www.ncei.noaa.gov/products/land-based-station/"
    "global-historical-climatology-network-daily"
)
