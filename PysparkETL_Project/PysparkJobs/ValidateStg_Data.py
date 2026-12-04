
import mysql.connector
import pandas as pd
import os
from datetime import datetime
from DB_Connection import get_connection

def main():
    # 1. Table names and validation rules
    tables = {
        "stg_customer": ("customer_id", ["customer_id", "name", "city"]),
        "stg_product": ("product_id", ["product_id", "product_name", "price"]),
        "stg_orders": ("order_id", ["order_id", "customer_id", "product_id", "quantity", "order_date"]),
        "stg_payment": ("payment_id", ["payment_id", "order_id", "payment_method", "amount"]),
        "stg_shipment": ("shipment_id", ["shipment_id", "order_id", "shipment_date"]),
        "stg_inventory": ("inventory_id", ["inventory_id", "product_id", "quantity"])
    }

    # 2. Quarantine folder
    QUARANTINE_FOLDER = "/opt/airflow/PysparkETL_Project/data/quarantine"
    os.makedirs(QUARANTINE_FOLDER, exist_ok=True)


    def validate_data():
        conn = get_connection()
        

        quarantine_list = []

        try:
            for table, rules in tables.items():

                id_column = rules[0]
                required_columns = rules[1]

                # Read data from MySQL
                df = pd.read_sql(f"SELECT * FROM `{table}`", conn)

                # Check whether required columns exist
                missing = [
                    c for c in required_columns
                    if c not in df.columns
                ]

                if missing:
                    print(f"{table}: Missing columns {missing}")
                    continue

                # Find rows with NULL values
                null_mask = df[required_columns].isna().any(axis=1)

                # Find rows with duplicate IDs
                duplicate_mask = (
                    df[id_column].notna()
                    & df.duplicated(subset=[id_column], keep=False)
                )

                # A row is invalid if it has NULLs or a duplicate ID
                invalid_mask = null_mask | duplicate_mask

                # Keep only invalid rows
                invalid_rows = df[invalid_mask].copy()

                if not invalid_rows.empty:

                    # Store source table name
                    invalid_rows.insert(0, "source_table", table)

                    # Store the reason for rejection
                    error_reasons = []

                    for index in invalid_rows.index:

                        reasons = []

                        if null_mask.loc[index]:
                            null_columns = [
                                col for col in required_columns
                                if pd.isna(df.loc[index, col])
                            ]
                            reasons.append(
                                "Missing values: " + ", ".join(null_columns)
                            )

                        if duplicate_mask.loc[index]:
                            reasons.append("Duplicate ID")

                        error_reasons.append("; ".join(reasons))

                    invalid_rows["error_reason"] = error_reasons

                    # Add invalid rows to the collection
                    quarantine_list.append(invalid_rows)

                # Print validation summary
                valid_rows = df[~invalid_mask]

                print(f"\nTable: {table}")
                print(f"Total rows: {len(df)}")
                print(f"Valid rows: {len(valid_rows)}")
                print(f"Quarantined rows: {len(invalid_rows)}")

            # 3. Save all invalid rows to a CSV file
            if quarantine_list:

                quarantine_df = pd.concat(
                    quarantine_list,
                    ignore_index=True
                )

                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

                file_path = os.path.join(
                    QUARANTINE_FOLDER,
                    f"quarantine_{timestamp}.csv"
                )

                quarantine_df.to_csv(file_path, index=False)

                print(f"\nQuarantine file saved: {file_path}")

            else:
                print("\nNo invalid rows found.")

        finally:
            conn.close()

    validate_data()

if __name__ == "__main__":
    main()