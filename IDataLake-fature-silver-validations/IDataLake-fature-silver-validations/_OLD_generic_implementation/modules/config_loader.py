"""Module for loading the configurations from config."""

import json
import os


class ConfigLoader:
    """Config loader for handling solution and table-specific configurations."""

    def __init__(self, logger, config_path: str):
        """
        Initiate the class instance with all configs.

        :param logger: - logging object
        :param config_path: - path to configs
        """
        self.config_path = config_path
        self.logger = logger

    def load_config(self, config_name: str) -> dict:
        """
        Load a JSON configuration file from the config directory.

        Parameters:
        - config_name (str): The name of the configuration file.

        Returns:
        - dict: Parsed JSON data from the configuration file.

        Raises:
        - FileNotFoundError: If the configuration file is not found.
        - json.JSONDecodeError: If there is an error in parsing the JSON file.
        """
        config_file_path = os.path.join(self.config_path, config_name)
        try:
            with open(config_file_path, "r") as file:
                self.logger.info(f"Loading configuration from {config_file_path}")
                return json.load(file)
        except FileNotFoundError as e:
            self.logger.error(f"Configuration file not found: {config_file_path}")
            raise e
        except json.JSONDecodeError as e:
            self.logger.error(f"Error parsing JSON configuration file: {config_file_path}")
            raise e
        except PermissionError:
            self.logger.error(f"Error no permissions to file: {config_file_path}")
            raise

    def load_solution_config(self) -> dict:
        """
        Wrap function to load the solution configuration.

        Returns:
        - dict: Solution configuration dictionary.
        """
        return self.load_config("solution_config.json")

    def load_table_configs(self, active_solutions):
        """
        Load table configurations from JSON files.

        :param active_solutions: List of active solutions to load tables for.
        :return: List of table configurations.
        """
        origin_config_path = self.config_path
        table_configs = []
        try:
            for solution in active_solutions:
                self.config_path = f"{origin_config_path}/table_configs/{solution['solution_name']}"
                self.logger.info(f"Reading from: {self.config_path}")
                data = self.load_config("table_config.json")
                if isinstance(data, list):
                    table_configs.extend(data)
                else:
                    table_configs.append(data)

            return table_configs
        except Exception as e:
            self.logger.info(f"Error in load_table_configs: {e}")
            raise
        finally:
            self.config_path = origin_config_path

    def load_environment_configs(self) -> dict:
        """
        Wrap function to load the table configurations.

        Returns:
        - dict: Table configurations dictionary.
        """
        return self.load_config("environment_config.json")
