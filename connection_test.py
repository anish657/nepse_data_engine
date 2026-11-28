from common.db import (
    check_database_connection,
    close_database_connection,
)


def main():

    try:
        if check_database_connection():
            print("Database connection successful!")
        else:
            print("Database connection failed!")

    finally:
        close_database_connection()


if __name__ == "__main__":
    main()