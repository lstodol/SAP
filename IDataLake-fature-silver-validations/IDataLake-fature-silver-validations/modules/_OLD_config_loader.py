import json
import os


class ConfigLoader:
    """Config loader for handling solution and table-specific configurations."""

    def __init__(self, logger, config_path: str):
        """
        Module for loading the configurations from config.

        :param logger: - logging object
        :param config_path: - path to configs
        """
        config_path = os.path.join(os.path.dirname(__file__), f".{config_path}")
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
        print(config_file_path)
        try:
            with open(config_file_path, "r") as file:
                self.logger.info(
                    f"Loading configuration from {config_file_path}...")
                return json.load(file)
        except FileNotFoundError as e:
            self.logger.error(
                f"Configuration file not found: {config_file_path}.")
            raise e
        except json.JSONDecodeError as e:
            self.logger.error(
                f"Error parsing JSON configuration file: {config_file_path}.")
            raise e
        except PermissionError:
            self.logger.error(
                f"Error - no permission to file: {config_file_path}.")
            raise

    def load_environments_config(self) -> dict:
        """
        Wrap function to load the environments configuration.

        Returns:
        - dict: Environments configurations dictionary.
        """
        return self.load_config("environments_config.json")

    def load_layers_config(self) -> dict:
        """
        Wrap function to load the layer configuration.

        Returns:
        - dict: Layers configuration dictionary.
        """
        return self.load_config("layers_config.json")

    def load_layer_source_configs(
            self,
            layer_config: dict,
            config_file_name: str = "source_config.json") -> dict:
        """
        Load layer source configuration from JSON files.

        :param layer_config: layer configuration.
        :return: List of layer table configurations.
        """
        table_configs = []
        try:
            layer_path = f"{self.config_path}/{layer_config['layer_name']}"
            self.logger.info(f"Reading from: {layer_path}...")
            for active_solution in layer_config["layer_active_solutions"]:
                self.logger.info(f" Folder: {active_solution}. ")
                data = self.load_config(
                    f"{layer_path}/{active_solution}/{config_file_name}")
                if isinstance(data, list):
                    table_configs.extend(data)
                else:
                    table_configs.append(data)

            return table_configs
        except Exception as e:
            self.logger.info(f"Error in load_layer_source_configs: {e}.")
            raise
