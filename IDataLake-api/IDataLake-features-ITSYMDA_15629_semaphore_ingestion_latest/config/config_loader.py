import yaml
from typing import Dict, Any, Optional, List
import os

class Config:
    def __init__(self, logger, env):
        self.meta_data_path = os.path.join(os.path.dirname(__file__), "metadata_schema.yaml")
        self.src_config_path = os.path.join(os.path.dirname(__file__), "sources_config.yaml")
        self.env_config_path = os.path.join(os.path.dirname(__file__), "environments_config.yaml")
        self.logger = logger
        self.env = env
        self.src_cfg: Dict[str, Dict[str, Any]] = {}
        self.env_cfg: Dict[str, Dict[str, Any]] = {}
        self.metadata: Dict[str, Dict[str, Any]] = {}
        self._load_src_cfg()
        self._load_env_cfg()
        
        #For next iteration/release detec env variable so it is not a param of function

    def _load_src_cfg(self):
        """Load and parse the YAML file."""
        with open(self.src_config_path, "r") as f:
            raw = yaml.safe_load(f)
        self.src_cfg = raw.get("sources", {})

    def _load_env_cfg(self):
        """Load and parse the YAML file."""
        with open(self.env_config_path, "r") as f:
            raw = yaml.safe_load(f)
        environments_all = raw.get("environments", {})
        self.env_cfg = environments_all[self.env]
        self._resolve_vars()
    
    def _resolve_vars(self):
        self.env_cfg["landing_path"] = self.env_cfg["landing_path"].format(**self.env_cfg)
        self.env_cfg["metadata_table"] = self.env_cfg["metadata_table"].format(**self.env_cfg)
        
        for layer in self.env_cfg["layers"]:
            for entry in ['uc_volume_path', 'uc_target_table_path']:
                if entry in self.env_cfg["layers"][layer] :
                    self.env_cfg["layers"][layer][entry] = self.env_cfg["layers"][layer][entry]\
                                                            .format(**self.env_cfg, **self.env_cfg["layers"][layer])

    def _load_metadata_schema(self):
        with open(self.meta_data_path, "r") as f:
            raw = yaml.safe_load(f)
        self.metadata = raw.get("sources", {})

    def get_source(self, name: str) -> Optional[Dict[str, Any]]:
        """Return config for a specific source."""
        return self.src_cfg.get(name)

    def get_active_sources(self) -> Dict[str, Dict[str, Any]]:
        """Return all sources marked as active."""
        return {
            name: cfg for name, cfg in self.src_cfg.items()
            if cfg.get("is_active", True)
        }

    def get_table_config(self, source_name: str, table_name: str) -> Optional[Dict[str, Any]]:
        """Return config for a specific table under a source."""
        source = self.get_source(source_name)
        if source:
            return source.get("tables", {}).get(table_name)
        return None

    def get_full_table_name(self, source_name: str, table_name: str, layer: str) -> Optional[str]:
        """Build full table name using schema and layer (bronze/silver/gold)."""
        source = self.get_source(source_name)
        table = self.get_table_config(source_name, table_name)
        if source and table:
            schema = source.get("source_schema") if layer == "bronze" else source.get("target_schema")
            target = table.get(f"{layer}_target")
            if schema and target:
                return f"{schema}.{target}"
        return None

    def get_active_names(self) -> List[str]:
        """Return names of active sources only."""
        return [name for name, cfg in self.src_cfg.items() if cfg.get("is_active", True)]
 
    def get_active_source_env_pairs(self):
        active_sources = self.get_active_sources()
        return [(source_item, {**self.env_cfg,
                **active_sources[source_item]}) for source_item in active_sources]
    
    def get_active_source_env_pairs_by_source_name(self, source_name):
        active = self.get_active_sources()
        filtered_active_sources = {k: v for k, v in active.items() if k == source_name}
        return [(source_item, {**self.env_cfg,
                **filtered_active_sources[source_item]}) for source_item in filtered_active_sources]
        
    def get_active_subsources_env_pairs(self, name = None, interface = None):
        active_sources = self.get_active_sources()
        config_list = []
        if interface:
            active_sources = {name: cfg for name, cfg in active_sources.items()
            if cfg.get("interface") == interface} 
        if name:
            active_sources = {k: v for k, v in active_sources.items() if k == name}
        for source_name, source_data in active_sources.items():
            base_info = {k: v for k, v in source_data.items() if k != 'tables'}
            if 'tables' in source_data:
                subsources_items = source_data['tables'].items()
            else:
                subsources_items = [(None, {})]
            
            for subsource_name, subsource_data in subsources_items:
                
                config_dict = {
                    'source': source_name,
                    'tables': subsource_name,
                    **self.env_cfg,
                    **base_info,
                    **subsource_data
                }
                
                config_list.append(config_dict)
        
        return config_list


