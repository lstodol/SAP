import json
import os
import sys
import logging

# Configure logging
LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"
logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)


def load_config(config_path):
    """Load the configuration file."""
    try:
        with open(config_path, "r", encoding="utf-8") as file:
            return json.load(file)
    except FileNotFoundError:
        logging.error(f"Config file not found: {config_path}")
        sys.exit(1)
    except json.JSONDecodeError:
        logging.error(f"Invalid JSON format in config file: {config_path}")
        sys.exit(1)


def save_config(config, config_path):
    """Save the updated configuration file atomically."""
    try:
        temp_path = f"{config_path}.tmp"
        with open(temp_path, "w", encoding="utf-8") as file:
            # json.dump(config, file, indent=2)
            json.dump(config, file, indent=2, ensure_ascii=False, sort_keys=False)
        os.replace(temp_path, config_path)  # Atomic operation
        logging.info("Config file updated successfully.")
    except Exception as e:
        logging.error(f"Failed to save config file: {e}")
        sys.exit(1)


def update_config(config, source_branch, target_branch):
    try:
        """Update 'is_active' based on branch merges."""
        branch_map = {
            "develop": "Development",
            "release": "Staging",
            "prod": "Production",
        }

        # if source_branch not in branch_map:
        #     logging.info(f"No config update required for source branch: {source_branch}")
        #     return config
        # logging.info(f"Update config for source branch: {source_branch} and releasing to {target_branch}")
        target_env = branch_map[target_branch]

        for env in config:
            env_name = env["environment_name"]
            if env_name == target_env:
                env["is_active"] = True
                logging.info(f"Activated {target_env}")
            else:
                env["is_active"] = False
                logging.info(f"Deactivated {env_name}")

        return config

    except Exception as e:
        logging.error(f"Failed update_config: {e}")
        raise


if __name__ == "__main__":
    # Get branch names from environment variables (set in Azure DevOps)
    source_branch = os.getenv("SOURCE_BRANCH")
    target_branch = os.getenv("TARGET_BRANCH")
    base_location = os.getenv("BASE_LOCATION")
    CONFIG_PATH = f"{base_location}/config/environment_config.json"

    if not source_branch or not target_branch:
        logging.error(
            "Missing required environment variables: SOURCE_BRANCH, TARGET_BRANCH"
        )
        sys.exit(1)

    logging.info(f"Processing branch merge: {source_branch} -> {target_branch}")

    config_data = load_config(CONFIG_PATH)
    updated_config = update_config(config_data, source_branch, target_branch)
    save_config(updated_config, CONFIG_PATH)
