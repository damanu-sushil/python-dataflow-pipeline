class GcpInfo:
    PROJECT_ID = "impactful-name-306810"
    BUCKET = "thehotelmate_ota_pricing_data"
    DATASET = "ota_details"
    TEMP_PATH = "gs://thehotelmate_ota_pricing_data/temp"
    ALL_FILEPATH = "gs://thehotelmate_ota_pricing_data/input/*.json"
    ARCHIVE_FOLDER_PATH = "archive/"
    ERROR_FOLDER_PATH = "errors/"
    DATASET_PATH = "impactful-name-306810.ota_details."

    @staticmethod
    def get_otas():
        return [
            "thehotelmate",
            "makemytrip",
            "goibibo",
            "trip_com",
            "agoda",
            "easemytrip",
            "expedia",
            "priceline",
            "booking_com",
            "bluepillow",
            "yatra",
            "hotels_com",
            "cleartrip",
            "trivago",
            "oyo"
        ]

# Example usage
# otas = GcpInfo.get_otas()
# print(otas)  # Output the list of OTAs
