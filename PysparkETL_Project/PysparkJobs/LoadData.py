
import pandas as pd
from DB_Connection import get_connection

def main():

    conn = get_connection()
    cursor = conn.cursor(buffered=True)

    # Exceptional table names
    table_overrides = {
        "trans_orders": "sales_fact",
        "trans_inventory": "inventory_fact"
    }

    try:

        # Find transformation tables
        cursor.execute("SHOW TABLES LIKE 'trans_%'")
        tables = [row[0] for row in cursor.fetchall()]

        for trans_table in tables:

            table_name = trans_table.replace("trans_", "", 1)

            if trans_table in table_overrides:
                final_table = table_overrides[trans_table]

            elif table_name in ["customer", "product"]:
                final_table = table_name + "_dim"

            else:
                final_table = table_name + "_fact"

            print(f"\nProcessing: {trans_table} -> {final_table}")

            # Check final table
            cursor.execute("SHOW TABLES LIKE %s", (final_table,))

            if not cursor.fetchone():
                print("Final table does not exist:", final_table)
                continue

            # Read transformation data
            cursor.execute(f"SELECT * FROM `{trans_table}`")
            rows = cursor.fetchall()

            # Get column names
            columns = [col[0] for col in cursor.description]

            # Create DataFrame
            df = pd.DataFrame(rows, columns=columns)

        
            # Clean NULL values
            df = df.map(
                lambda x: x.strip() if isinstance(x, str) else x
            )

            df = df.replace(r"^\s*$", pd.NA, regex=True)
            df = df.replace(r"(?i)^null$", pd.NA, regex=True)

            # Replace NULL values in name column
            if "name" in df.columns:
                df["name"] = df["name"].fillna("Unknown")

            # Replace NULL values in other columns
            for col in df.columns:

                if col.endswith("_id"):
                    continue

                if "date" in col.lower():
                    continue

                df[col] = df[col].fillna("Default")
                    
            # Convert ID columns to numeric
            for col in df.columns:
                if col.endswith("_id"):
                    df[col] = pd.to_numeric(
                        df[col], errors="coerce"
                    )


            # Remove records with missing or invalid IDs
            for col in df.columns:
                if col.endswith("_id"):
                    df[col] = pd.to_numeric(df[col], errors="coerce")

            # Handle price column
            if "price" in df.columns:
                df["price"] = pd.to_numeric(df["price"], errors="coerce")
                df["price"] = df["price"].fillna(0)

            if "warehouse_id" in df.columns:
                df["warehouse_id"] = df["warehouse_id"].fillna(1).astype(int)

            
            # Convert all date columns dynamically
            for col in df.columns:
            
                if "date" in col.lower():
                    df[col] = pd.to_datetime(
                        df[col], errors="coerce"
                        ).dt.strftime("%Y-%m-%d")
                    df[col] = df[col].fillna("2000-01-01")

            # Get primary key
            cursor.execute(
                f"SHOW KEYS FROM `{final_table}` WHERE Key_name = 'PRIMARY'"
            )

            primary_key = cursor.fetchone()[4]

            # Remove NULL IDs
            df = df.dropna(subset=[primary_key])

            # Remove duplicate IDs within source data
            df = df.drop_duplicates(subset=[primary_key])

            # Get existing IDs from final table
            cursor.execute(
                f"SELECT `{primary_key}` FROM `{final_table}`"
            )

            existing_ids = {row[0] for row in cursor.fetchall()}

            # Keep only new records
            df = df[~df[primary_key].isin(existing_ids)]

            if df.empty:
                print("No new records available")
                continue

            print("New records to insert:", len(df))
            if final_table == "inventory_fact":

                cursor.execute("SELECT product_id FROM product_dim")
                valid_ids = [row[0] for row in cursor.fetchall()]

                print("Product IDs in product_dim:", valid_ids)
                print("Product IDs in inventory:", df["product_id"].tolist())

                df["product_id"] = pd.to_numeric(
                    df["product_id"], errors="coerce"
                    )

                df = df[df["product_id"].isin(valid_ids)]

                print("Valid inventory records:", len(df))
            
            if final_table == "sales_fact":

                # Get valid customer IDs
                cursor.execute("SELECT customer_id FROM customer_dim")
                customer_ids = [row[0] for row in cursor.fetchall()]

                # Get valid product IDs
                cursor.execute("SELECT product_id FROM product_dim")
                product_ids = [row[0] for row in cursor.fetchall()]

                # Keep only matching customer and product IDs
                df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")
                df["product_id"] = pd.to_numeric(df["product_id"], errors="coerce")

                df = df[
                    df["customer_id"].isin(customer_ids) &
                    df["product_id"].isin(product_ids)
                ]
                cursor.execute("SELECT order_id FROM sales_fact")
                valid_ids = [row[0] for row in cursor.fetchall()]
                
                df = df[df["order_id"].isin(valid_ids)]
                
                print("Valid payment records:", len(df))
                

                print("Valid sales records:", len(df))

            if final_table == "payment_fact":

                    cursor.execute("SELECT order_id FROM sales_fact")
                    valid_ids = [row[0] for row in cursor.fetchall()]

                    df = df[df["order_id"].isin(valid_ids)]

                    print("Valid payment records:", len(df))

            if final_table == "shipment_fact":

                cursor.execute("SELECT order_id FROM sales_fact")
                valid_order_ids = [row[0] for row in cursor.fetchall()]

                df["order_id"] = pd.to_numeric(
                    df["order_id"], errors="coerce"
                )

                df = df[df["order_id"].isin(valid_order_ids)]

                print("Valid shipment records:", len(df))

            # Convert to Python records
            df = df.astype(object)
            data = df.values.tolist()

            # Dynamic INSERT
            column_names = ", ".join(f"`{col}`" for col in columns)
            placeholders = ", ".join(["%s"] * len(columns))

            insert_query = f"""
                INSERT INTO `{final_table}` ({column_names})
                VALUES ({placeholders})
            """

            cursor.executemany(insert_query, data)

            conn.commit()

            print(
                f"Successfully loaded {cursor.rowcount} records "
                f"into {final_table}"
            )

    except Exception as e:
        conn.rollback()
        print("Error:", e)

    finally:
        cursor.close()
        conn.close()

    print("\nFinal loading completed!")



if __name__ == "__main__":
    main()