import os
import psycopg2
import pandas as pd
from pathlib import Path
import csv
from datetime import datetime
import sqlite3
import warnings

warnings.filterwarnings("ignore")


class CbsExtraction:
    """
    A class to handle CBS data extraction and processing.
    """

    def __init__(self, output_path):
        """
        Initialize the CbsExtraction class.

        Args:
            output_path (str): Path to save output files.
        """
        self.output_path = output_path

    def connect_to_db(self, port):
        """
        Create a connection to the database.

        Args:
            port (int): Port number for the database connection.

        Returns:
            tuple: A cursor and connection object.
        """
        try:
            conn = psycopg2.connect(
                dbname="master",
                user="postgres",
                password="wGMCAE6zFHcyrBmXtus97JPanxvkY4fb",
                host="0.0.0.0",
                port=port,  # Use the port parameter instead of hardcoded 5432
            )
            
            conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
            return conn.cursor(), conn
        except psycopg2.Error as e:
            print(f"Error connecting to the database on port {port}: {e}")
            return None, None

    def get_mapping_file(self):
        """
        Read the mapping file.

        Returns:
            DataFrame: A pandas DataFrame containing the mapping file data.
        """
        try:
            mapping_file = pd.read_csv("mapping_file.csv")
            mapping_file["Facility ID"] = mapping_file["Facility ID"].str.strip()
            return mapping_file
        except FileNotFoundError:
            print("Mapping file not found.")
            return None

    def fetch_data_as_dataframe(self, cursor, query, params=None):
        """
        Fetch data from the database and return it as a pandas DataFrame.

        Args:
            cursor: Database cursor.
            query (str): SQL query to execute.
            params (tuple): Parameters for the query.

        Returns:
            DataFrame: A pandas DataFrame containing the query results.
        """
        try:
            cursor.execute(query, params)
            data = cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
            return pd.DataFrame(data, columns=columns)
        except Exception as e:
            print(f"Error fetching data: {e}")
            return pd.DataFrame()

    def show_final_summary(self, expected_files):
        """Prints a summary of files generated during the run."""
        print("\n" + "="*50)
        print("DATAFRAME PROCESSING SUMMARY")
        print("="*50)
        print(f"{'File Name':<35} | {'Status':<10}")
        print("-" * 50)
        
        for file in expected_files:
            path = Path(self.output_path) / file
            status = "✅ CREATED" if path.exists() else "❌ MISSING"
            print(f"{file:<35} | {status}")
        print("="*50 + "\n")


    def log(
        self,
        processing_time,
        province="",
        district="",
        facility="",
        site_code="",
        filename="",
        first_date="",
        last_date="",
        db_size="",
        version="",
        comment="",
        ehr_type="",
        people_registered="",
        patients_attended="",
    ):
        """
        Log processing details to a CSV file.

        Args:
            processing_time (str): Time of processing.
            province (str): Province name.
            district (str): District name.
            facility (str): Facility name.1
            site_code (str): Site code.
            filename (str): File name.
            first_date (str): First date of EHR usage.
            last_date (str): Last date of EHR usage.
            db_size (str): Database size.
            version (str): Version information.
            comment (str): Comments.
            ehr_type (str): EHR type.
            people_registered (str): Number of people registered.
            patients_attended (str): Number of patients attended.
        """
        df = pd.DataFrame(
            {
                "Time File Processed": [processing_time],
                "Province": [province],
                "District": [district],
                "Facility": [facility],
                "Site Code": [site_code],
                "File Name": [filename],
                "Date site first used EHR": [first_date],
                "Date site last used EHR": [last_date],
                "Database Size": [db_size],
                "Version": [version],
                "Comments": [comment],
                "EHR Type": [ehr_type],
                "Number of people registered": [people_registered],
                "Number of patients": [patients_attended],
            }
        )
        log_file_path = Path(self.output_path) / "log.csv"
        df.to_csv(log_file_path, mode="a", index=False, header=not log_file_path.exists())


def get_facilities_for_mobile_app(cbs_extraction, facilities_for_dpl): 
    facilities_for_dpl  = tuple(facilities_for_dpl)
    query_facilities = """
            SELECT
                distinct tenant_id
            FROM consultation.patient
            WHERE tenant_id Not IN %s
            and time >= '2024-01-01'
        """
    cur_mart_mob, conn_mob = cbs_extraction.connect_to_db(port=5433) 
    if not cur_mart_mob:
        raise Exception("Failed to establish connections to mobile databases.")
    cur_mart_mob.execute(query_facilities, (facilities_for_dpl,))
    facilities_for_mobile_processing = cur_mart_mob.fetchall()

    return [item[0] for item in facilities_for_mobile_processing]

def get_facilities_for_dpl(cbs_extraction): 
    query_facilities = """
            SELECT
                distinct tenant_id
            FROM consultation.patient
            WHERE time >= '2024-01-01'
        """
    cur_mart_dpl, conn_dpl = cbs_extraction.connect_to_db(port=5432) 
    if not cur_mart_dpl:
        raise Exception("Failed to establish connections to dpl database.")
    cur_mart_dpl.execute(query_facilities,)
    facilities_for_mobile_processing = cur_mart_dpl.fetchall()
    return [item[0] for item in facilities_for_mobile_processing]

def batch_facilities(data, batch_size):
    for i in range(0, len(data), batch_size):
        yield data[i:i + batch_size]


def process_data_from_databases(cbs_extraction, facilities_dpl, facilities_mobile):
    """
    Process data from two databases and combine results into two DataFrames:
    df_last_date_updated and df_merged.

    Args:
        cbs_extraction: Instance of the CbsExtraction class.
        facilities: List of facility IDs to process.

    Returns:
        tuple: df_last_date_updated, df_merged
    """
    # Establish connections to both databases
    cur_mart_dpl, conn_dpl = cbs_extraction.connect_to_db(port=5432)
    conn_mobile = None
    
    if not cur_mart_dpl:
        raise Exception("Failed to establish connections to dpl database.")

    # Define the facilities as a tuple for SQL queries
    facilities_dpl = tuple(facilities_dpl)
    facilities_mobile = tuple(facilities_mobile)

    # Function to process data from a single database
    def process_single_database(cursor, facilities_tuple, database_name = ""):
        print()
        print("...................................................................")
        print(f"Processing data from {database_name} database...")
        # Query for positives from HTS
        print("get people attended today")

        query_attendance = """
            SELECT
                p.tenant_id,
                DATE(p."time") AS visit_day,
                pr.sex,
                COUNT(*) AS patient_count
            FROM
                consultation.patient p
            JOIN
                client.person pr ON p.person_id = pr.person_id
            WHERE
                DATE(p."time") <= CURRENT_DATE and p.time >= '2020-01-01' and p.tenant_id IN %s
            GROUP BY
                p.tenant_id,
                DATE(p."time"),
                pr.sex
            ORDER BY
                p.tenant_id,
                visit_day,
                pr.sex;
            """
        cursor.execute(query_attendance, (facilities_tuple,))
        data_attendance = cursor.fetchall()
        columns_attendance = [desc[0] for desc in cursor.description]
        df_attendance = pd.DataFrame(data_attendance, columns=columns_attendance)
        # Add source column
        df_attendance['Source'] = database_name
        df_attendance.to_csv(f"people_attended_today_{database_name}.csv", index=False)
        print("people attended today", df_attendance.shape)

        print("hts")
        query_hts = """
                SELECT
                    cp.birthdate,
                    cp.sex,
                    cp.firstname,
                    cp.lastname,
                    cp.religion,
                    cp.education,
                    cp.marital,
                    cp.occupation,
                    cp.town,
                    cp.city,
                    h.tenant_id as "Facility ID",
                    h.time AS "Event_date",
                    h.time as "HTS Time",
                    h.patient_id,
                    h.laboratory_investigation_id,
                    p.test,
                    p.person_id,
                    h.hts_number AS "HTS Number",
                    h.reason_for_not_initiating_art,
                    h.time AS "Date of HIV Test",
                    h.entry_point AS "Entry Point",
                    h.purpose AS "Reason for HIV Test",
                    h.hts_type AS "Test Method",
                    p.result AS HIV_Result,
                    h.pregnant AS "Pregnant during HIV Test",
                    'hts' AS "Source of Positive"
                FROM consultation.hts h
                INNER JOIN consultation.person_investigation p 
                    ON h.laboratory_investigation_id = p.person_investigation_id
                LEFT JOIN client.person cp
                    ON p.person_id = cp.person_id
                WHERE (p.result = 'POSITIVE' or p.result = 'NEGATIVE') AND h.tenant_id IN %s
                AND h.purpose <> 'Retesting for ART initiation'
                AND h.time IS NOT NULL
                AND cp.birthdate IS NOT NULL
                AND h.time > '2024-01-01'
                AND h.time < DATE_TRUNC('day', CURRENT_DATE) + INTERVAL '1 day'
        """
        cursor.execute(query_hts, (facilities_tuple,))
        data_hts = cursor.fetchall()
        columns_hts = [desc[0] for desc in cursor.description]
        df_positives_from_hts = pd.DataFrame(data_hts, columns=columns_hts)

        print("cbs")
        # Query for positives from CBS
        query_cbs = """
            SELECT
                cp.birthdate,
                cp.sex,
                cp.firstname,
                cp.lastname,
                cp.religion,
                cp.education,
                cp.marital,
                cp.occupation,
                cp.town,
                cp.city,
                c.tenant_id as "Facility ID",
                c.date_of_hiv_test AS "Event_date",
                c.person_id,
                c.date_of_hiv_test AS "Date of HIV Test",
                'POSITIVE' AS HIV_Result,
                'cbs' AS "Source of Positive"
            FROM consultation.cbs c
            LEFT JOIN client.person cp
                ON c.person_id = cp.person_id
            WHERE c.date_of_hiv_test IS NOT NULL
            AND c.tenant_id IN %s
            AND cp.birthdate IS NOT NULL
            AND c.date_of_hiv_test > '2024-01-01';
        """
        cursor.execute(query_cbs, (facilities_tuple,))
        data_cbs = cursor.fetchall()
        columns_cbs = [desc[0] for desc in cursor.description]
        df_positives_from_cbs = pd.DataFrame(data_cbs, columns=columns_cbs)

        # Combine HTS and CBS data
        df_positives = pd.concat([df_positives_from_hts, df_positives_from_cbs]).drop_duplicates(subset=['person_id'])
        df_positives['Cleaned_Event_date'] = pd.to_datetime(df_positives['Event_date'], errors='coerce').dt.date

        person_ids_for_positives = tuple(set(df_positives['person_id']))
        
        print("Total positives >>>", len(person_ids_for_positives))

        # Calculate age
        df_positives["birthdate"] = pd.to_datetime(df_positives["birthdate"], errors='coerce')
        df_positives["Cleaned_Event_date"] = pd.to_datetime(df_positives["Cleaned_Event_date"], errors='coerce')
        
        df_positives = df_positives.dropna(subset=['birthdate'])
        df_positives = df_positives.dropna(subset=['Cleaned_Event_date'])

        df_positives["age"] = (df_positives["Cleaned_Event_date"] - df_positives["birthdate"]).dt.days // 365  # Convert days to years

        # Define age bins and labels
        bins = [-1, 4, 9, 14, 19, 24, 29, 34, 39, 44, 49, float('inf')]  # 50+ as the last bin
        labels = ["Age 0-4", "Age 5-9", "Age 10-14", "Age 15-19", "Age 20-24", 
            "Age 25-29", "Age 30-34", "Age 35-39", "Age 40-44", "Age 45-49", "Age 50+"]
        # Assign age bins
        df_positives["age_bin"] = pd.cut(df_positives["age"], bins=bins, labels=labels, right=True)

        
        '''u. extract data from art for art initiation'''
        print("art")
        art_query = """
                SELECT  
                    art_id,person_id,
                    date as "Art_Initiation_Date",
                    tenant_id as "Facility ID"
                FROM consultation.art 
                where person_id in %s
                and tenant_id in %s
                and date is not null
            """
        cursor.execute(art_query, (person_ids_for_positives,facilities_tuple,))
        data_art = cursor.fetchall()
        columns_art = [desc[0] for desc in cursor.description]
        df_art = pd.DataFrame(data_art, columns= columns_art) 
        df_art.drop_duplicates(subset=['person_id'], keep='last',inplace = True)

        person_ids_with_initiation = set(df_art['person_id'])
        all_person_ids = set(person_ids_for_positives)
        ids_to_be_fetched = tuple(all_person_ids - person_ids_with_initiation)
        print("ids for art initiation to be fetched",len(ids_to_be_fetched))


        '''u1. extract art initiation from art current status'''
        print("extract art initiation")
        art_current_query = """
                                 SELECT DISTINCT ON (ac.art_id) 
                                    a.person_id,
                                    ac.art_id, 
                                    ac.date as "Art_Initiation_Date",
                                    ac.tenant_id as "Facility ID"
                                 FROM consultation.art_current_status ac
                                 LEFT JOIN consultation.art a ON ac.art_id = a.art_id
                                 where ac.tenant_id in %s
                                 and a.person_id in %s
                                 """
        cursor.execute(art_current_query, (facilities_tuple,ids_to_be_fetched,))
        data_art_current = cursor.fetchall()
        columns_art_current = [desc[0] for desc in cursor.description]
        df_art_start_date = pd.DataFrame(data_art_current, columns= columns_art_current) 
        df_art_start_date.drop_duplicates(subset=['person_id'], keep='first',inplace = True)

        #merge art initiations
        df_art_initiation = pd.concat([df_art,df_art_start_date])
        art_ids = tuple(set(df_art_initiation['person_id']))

          # viral load:
        print("viral load")
        vl_query = """
                                 SELECT  
                                    ps.person_id,
                                    ps.date as "Viral load date",
                                    ps.tenant_id as "Facility ID"
                                 FROM consultation.person_investigation ps
                                 where ps.tenant_id in %s
                                 and ps.person_id in %s
                                 and ps.test = 'Viral Load'
                                 and ps.date is not null
        """
        cursor.execute(vl_query, (facilities_tuple,art_ids,))
        data_vl = cursor.fetchall()
        columns_vl = [desc[0] for desc in cursor.description]
        df_vl = pd.DataFrame(data_vl, columns= columns_vl) 
        df_vl = df_vl.sort_values(by=['Viral load date'], ascending=True)
        df_vl.drop_duplicates(subset=['person_id'], keep='first',inplace = True)

        # art appointment:
        print("art appointment")
        art_appointment = """
                                 SELECT  
                                    ap.art_id,
                                    p.person_id,
                                    ap.date as "Appointment Date",
                                    ap.tenant_id as "Facility ID",
                                    ap.visit_date,
                                    ap.appointment_outcome
                                 FROM consultation.art_appointment ap
                                 left join consultation.art p
                                     on ap.art_id  = p.art_id
                                 where ap.tenant_id in %s
                                 and p.person_id in %s
                                 and ap.date is not null
        """
        cursor.execute(art_appointment, (facilities_tuple,art_ids,))
        data_art_appointment = cursor.fetchall()
        columns_art_appointment = [desc[0] for desc in cursor.description]
        df_art_appointment = pd.DataFrame(data_art_appointment, columns= columns_art_appointment) 
        df_art_appointment = df_art_appointment.sort_values(by=['Appointment Date'], ascending=True)
        df_art_appointment.drop_duplicates(subset=['art_id'], keep='first',inplace = True)


          # art visit:
        print("art visit")
        art_visit = """
                                 SELECT  
                                    av.art_id,
                                    p.time as "Art Visit Date",
                                    av.tenant_id as "Facility ID"
                                 FROM consultation.art_visit av
                                 left join consultation.patient p
                                     on av.patient_id  = p.patient_id
                                 left join consultation.art a
                                     on av.art_id  = a.art_id
                                 where av.tenant_id in %s
                                 and a.person_id in %s
                                 and p.time is not null
        """
        cursor.execute(art_visit, (facilities_tuple,art_ids,))
        data_art_visit = cursor.fetchall()
        columns_art_visit = [desc[0] for desc in cursor.description]
        df_art_visit = pd.DataFrame(data_art_visit, columns= columns_art_visit) 
        df_art_visit = df_art_visit.sort_values(by=['Art Visit Date'], ascending=True)
        df_art_visit.drop_duplicates(subset=['art_id'], keep='first',inplace = True)

        print("saving")
        # Add source column to all intermediate files
        df_positives['Source'] = database_name
        df_art_initiation['Source'] = database_name
        df_vl['Source'] = database_name
        df_art_appointment['Source'] = database_name
        df_art_visit['Source'] = database_name
        
        df_positives.to_csv(f"positives_{database_name}.csv", index=False)
        df_art_initiation.to_csv(f"art_initiation_{database_name}.csv", index=False) 
        df_vl.to_csv(f"viral_load_{database_name}.csv", index=False)
        df_art_appointment.to_csv(f"art_appointment_{database_name}.csv", index=False)
        df_art_visit.to_csv(f"art_visit_{database_name}.csv", index=False)

        print("saved art appointment and visit data")

        # Merge everything
        df_merged_temp = pd.merge(df_positives,df_art_initiation,on ='person_id', how = 'left')
        df_merged = pd.merge(df_merged_temp,df_art_appointment,on = ['person_id'], how = 'left')

    
        print("mappig")
        df_mapping = pd.read_csv("mapping_file.csv")
        df_mapping = df_mapping[[
        'Province','Recency District','Facility','Facility ID'
        ]]
        df_mapping.rename(columns={'Recency District':'District','Facility ID':'tenant_id'}, inplace=True)
        df_mapping = df_mapping.drop_duplicates(subset='tenant_id')

        df_merged = pd.merge(df_merged,df_mapping, left_on='Facility ID', right_on='tenant_id', how='left')

        df_merged = df_merged.drop_duplicates(subset='person_id')

        # Query for last date updated
        query_last_date = """
            SELECT tenant_id, MAX(time) AS last_date
            FROM consultation.patient
            WHERE time < DATE_TRUNC('day', CURRENT_DATE) + INTERVAL '1 day'
            AND tenant_id IN %s
            GROUP BY tenant_id;
        """
        cursor.execute(query_last_date, (facilities_tuple,))
        data_last_date = cursor.fetchall()
        columns_last_date = [desc[0] for desc in cursor.description]
        df_last_date_updated = pd.DataFrame(data_last_date, columns=columns_last_date)

        return df_merged, df_last_date_updated, df_attendance

    # Process data from dpl database.................................
    df_positives_dpl, df_last_date_updated_dpl, df_attendance_dpl = process_single_database(cur_mart_dpl, facilities_dpl, "dpl")

    # Process data from the mobile database in batches.....................................................
    facilities_list = list(facilities_mobile)

    df_all_positives = pd.DataFrame()
    df_all_last_updated = pd.DataFrame()
    df_all_attendance = pd.DataFrame()
    count = 1
    # Loop through batches
    for batch in batch_facilities(facilities_list, batch_size=50):
        print(f"Processing batch {count} of {len(facilities_list) // 50 + 1}...")
        
        batch_tuple = tuple(batch)
        cur_mart_mob, conn_mob = cbs_extraction.connect_to_db(port=5433)

        df_pos, df_updated, df_att = process_single_database(cur_mart_mob, batch_tuple, "mobile")

        df_all_positives = pd.concat([df_all_positives, df_pos], ignore_index=True)
        df_all_last_updated = pd.concat([df_all_last_updated, df_updated], ignore_index=True)
        df_all_attendance = pd.concat([df_all_attendance, df_att], ignore_index=True)
        count += 1

    # Final result
    df_positives_mobile = df_all_positives
    df_last_date_updated_mobile = df_all_last_updated

    print("Size for df_positives_dpl",df_positives_dpl.shape)
    print("Size for df_positives_mobile",df_positives_mobile.shape)
    # Combine results from both databases
    df_positives_dpl['Source'] = 'dpl'
    df_positives_mobile['Source'] = 'mobile'
    df_merged = pd.concat([df_positives_dpl, df_positives_mobile]).drop_duplicates(subset=['person_id'])

    # Add a source column to each DataFrame
    df_last_date_updated_dpl["Source"] = "dpl"
    df_last_date_updated_mobile["Source"] = "mobile"

    # Combine the attendance data
    df_attendance_dpl['Source'] = 'dpl'
    df_all_attendance['Source'] = 'mobile'
    df_combined_attendance = pd.concat([df_attendance_dpl, df_all_attendance])
    df_combined_attendance.to_csv("people_attended_combined.csv", index=False)

    # Combine the two DataFrames
    df_last_date_updated = pd.concat([df_last_date_updated_dpl, df_last_date_updated_mobile])

    # Sort by tenant_id and last_date to ensure the latest date is selected
    df_last_date_updated = df_last_date_updated.sort_values(by=["tenant_id", "last_date"], ascending=[True, False])

    # Drop duplicates, keeping the latest last_date for each tenant_id
    df_last_date_updated = df_last_date_updated.drop_duplicates(subset=["tenant_id"], keep="first")

    # Reset index for a clean DataFrame
    df_last_date_updated.reset_index(drop=True, inplace=True)

    conn_dpl.close()
    if conn_mobile: # Check if conn_mobile was assigned a value before closing
        conn_mobile.close()

    return df_last_date_updated, df_merged, df_positives_mobile, df_positives_dpl


if __name__ == "__main__":
    # Initialize the CbsExtraction class
    cbs_extraction = CbsExtraction("./")

    # Read the mapping file
    mapping_file = cbs_extraction.get_mapping_file()
    if mapping_file is None:
        exit("Mapping file is required to proceed.")

    # Create log file if it doesn't exist
    log_file_path = Path(cbs_extraction.output_path) / "log.csv"
    if not log_file_path.exists():
        log_file_header = [
            "Time File Processed",
            "Province",
            "District",
            "Facility",
            "Site Code",
            "File Name",
            "Number of people registered in EHR",
            "Number of people without date of HIV test",
        ]
        with open(log_file_path, "w") as file:
            writer = csv.writer(file)
            writer.writerow(log_file_header)

    # Establish connections to both databases
    cur_mart_dpl, conn_dpl = cbs_extraction.connect_to_db(port=5432)
    cur_mart_mob, conn_mob = cbs_extraction.connect_to_db(port=5433)

    if not cur_mart_dpl or not cur_mart_mob:
        exit("Failed to establish database connections.")

    # Define the facilities to process
    print("getting facilities to process from dpl server")
    facilities_to_be_processed_dpl = get_facilities_for_dpl(cbs_extraction)
    print(len(facilities_to_be_processed_dpl))
    print("getting facilities to process from mobile server")
    facilities_to_be_processed_mobile = get_facilities_for_mobile_app(cbs_extraction, facilities_to_be_processed_dpl)
    print(len(facilities_to_be_processed_mobile))
    
    # Process data from both databases
    df_last_date_updated, df_merged,df_positives_mobile,df_positives_dpl = process_data_from_databases(cbs_extraction, facilities_to_be_processed_dpl,facilities_to_be_processed_mobile)
    
    
    tracked_codes = ["ZW000A23", "ZW000A01", "ZW020326", "ZW030504","ZW040189", "ZW050406", "ZW030203", "ZW000A19","ZW000A13",
        "ZW040261", "ZW040748","ZW050630","ZW020432",
        "ZW03070B","ZW030249",
        "ZW02050B","ZW04040D","ZW04050B","ZW05040B","ZW030252"]
    
    organisation_zach = ["ZW03070B","ZW030249",
        "ZW02050B","ZW04040D","ZW04050B","ZW05040B","ZW030252"]
    
    organisation_zimttech = ["ZW000A23", "ZW000A01", "ZW020326", "ZW030504","ZW040189", 
                             "ZW050406", "ZW030203", "ZW000A19","ZW000A13",
                             "ZW040261", "ZW040748","ZW050630","ZW020432"]


    # Create a new column 'status'
    df_merged['Track status'] = df_merged['tenant_id'].apply(lambda x: 'tracked' if x in tracked_codes else 'not tracked')
    df_merged['track_organisation'] = ''
    # Assign 'zach' to rows where facility_code is in organisation_zach
    df_merged.loc[df_merged['tenant_id'].isin(organisation_zach), 'track_organisation'] = 'zach'
    # Assign 'zimttech' to rows where facility_code is in organisation_zimttech
    df_merged.loc[df_merged['tenant_id'].isin(organisation_zimttech), 'track_organisation'] = 'zimttech'


    df_last_date_updated['Track status'] = df_last_date_updated['tenant_id'].apply(lambda x: 'tracked' if x in tracked_codes else 'not tracked')
    df_last_date_updated['track_organisation'] = ''
    # Assign 'zach' to rows where facility_code is in organisation_zach
    df_last_date_updated.loc[df_last_date_updated['tenant_id'].isin(organisation_zach), 'track_organisation'] = 'zach'
    # Assign 'zimttech' to rows where facility_code is in organisation_zimttech
    df_last_date_updated.loc[df_last_date_updated['tenant_id'].isin(organisation_zimttech), 'track_organisation'] = 'zimttech'

    # Cleaning logic ....................................................................
    # cleaning last_date_updated......................................
    df_mapping = pd.read_csv("mapping_file.csv")
    df_mapping = df_mapping[[
    'Province','Recency District','Facility','Facility ID'
    ]]
    df_mapping.rename(columns={'Recency District':'District','Facility ID':'tenant_id'}, inplace=True)
    df_mapping = df_mapping.drop_duplicates(subset='tenant_id')
    df_last_date_updated = pd.merge(df_last_date_updated,df_mapping, on = 'tenant_id', how = 'left')
    df_last_date_updated = df_last_date_updated.drop_duplicates(subset='tenant_id')
    df_cleaned = df_last_date_updated.dropna(subset=['Province'])
    df_cleaned['Province'] = df_cleaned['Province'].str.strip().replace({'Mash West': 'Mashonaland West'})
    df_cleaned['Province'] = df_cleaned['Province'].str.strip().replace({'Mash West ': 'Mashonaland West'})

    #cleaning merged...................................................
    df_merged['Province'] = df_merged['Province'].str.strip().replace({'Mash West': 'Mashonaland West'})
    df_merged['Province'] = df_merged['Province'].str.strip().replace({'Mash West ': 'Mashonaland West'})
    df_merged = df_merged.dropna(subset=['Province'])
    df_merged = df_merged[df_merged['age'] >= 0]
    # Create the new column based on the conditions
   # Initialize columns first to ensure they always exist
    df_merged['recency tracking'] = "Not tracked"
    if 'Recency Result' not in df_merged.columns:
     df_merged['Recency Result'] = None

# Vectorized update (faster and safer than .apply)
if not df_merged.empty:
    mask = (
        (df_merged['Province'].isin(['Harare', 'Bulawayo'])) | 
        (df_merged['District'] == 'Zvimba')
    ) & (df_merged['age'] >= 15)
    
    df_merged.loc[mask, 'recency tracking'] = "Tracked"

# This will no longer throw a KeyError
    df_merged.loc[df_merged['recency tracking'] == "Not tracked", 'Recency Result'] = None

    # Define the list of ANC-related reasons
    anc_related_reasons = [
        "ANC",
        "ANC 1st contact",
        "ANC 2nd+ contact (Pregnant and L&D)",
        "L/D",
        "ANC 2nd+ contact (Breastfeeding)",
        "Post ANC 1 (Breastfeeding)",
        "Post Delivery to Know HIV Status",
        "Post Delivery"
    ]

    # Apply the condition and update the column
    df_merged['Reason for HIV Test'] = df_merged.apply(
        lambda row: "Know HIV Status"
        if row['sex'] == "MALE" and row['Reason for HIV Test'] in anc_related_reasons
        else row['Reason for HIV Test'],
        axis=1
    )

    # Save the results to CSV files with Source information included
    df_cleaned.to_csv("last_updated.csv", index=False)
    df_merged.to_csv("cbs_tracker.csv", index=False)

    print("Data processing complete. Results saved to 'last_updated.csv' and 'cbs_tracker.csv'.")
    def show_final_summary(self, expected_files):
        """Prints a professional summary including row counts and timestamps."""
        print("\n" + "="*110)
        print(f"DATAFRAME PROCESSING SUMMARY - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*110)
        print(f"{'File Name':<30} | {'Status':<12} | {'Rows':<12} | {'Last Modified'}")
        print("-" * 110)
        
        for file in expected_files:
            path = Path(self.output_path) / file
            if path.exists():
                status = "✅ CREATED"
                # Get the row count (subtract 1 for header)
                try:
                    with open(path, 'r') as f:
                        row_count = sum(1 for line in f) - 1
                        row_count = max(0, row_count) # Ensure it doesn't show -1 for empty files
                except Exception:
                    row_count = "Error"
                
                mtime = os.path.getmtime(path)
                timestamp = datetime.fromtimestamp(mtime).strftime('%Y-%m-%d %H:%M:%S')
            else:
                status = "❌ MISSING"
                row_count = "N/A"
                timestamp = "N/A"
                
            print(f"{file:<30} | {status:<12} | {row_count:<12} | {timestamp}")
        print("="*110 + "\n")