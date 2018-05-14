#!/usr/bin/env python3
"""
Data Virtualization Platform
Provides unified access to disparate data sources without physical data movement
"""

import json
import yaml
from typing import Dict, List, Any, Optional, Union
from dataclasses import dataclass
from abc import ABC, abstractmethod
import logging
import sqlite3
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool
import pymongo
from pathlib import Path
import redis
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class DataSource:
    """Data source configuration"""
    name: str
    type: str  # sql, mongodb, redis, file, api
    connection_string: str
    schema_name: Optional[str] = None
    metadata: Optional[Dict] = None

@dataclass
class VirtualTable:
    """Virtual table definition"""
    name: str
    source_name: str
    source_table: str
    columns: List[Dict[str, Any]]
    filters: Optional[Dict] = None
    transformations: Optional[List[Dict]] = None

class DataSourceConnector(ABC):
    """Abstract base class for data source connectors"""
    
    @abstractmethod
    def connect(self) -> bool:
        """Establish connection to data source"""
        pass
    
    @abstractmethod
    def execute_query(self, query: str, params: Dict = None) -> pd.DataFrame:
        """Execute query and return results"""
        pass
    
    @abstractmethod
    def get_schema(self) -> Dict:
        """Get schema information"""
        pass
    
    @abstractmethod
    def close(self):
        """Close connection"""
        pass

class SQLConnector(DataSourceConnector):
    """SQL database connector"""
    
    def __init__(self, data_source: DataSource):
        self.data_source = data_source
        self.engine = None
    
    def connect(self) -> bool:
        """Connect to SQL database"""
        try:
            self.engine = create_engine(
                self.data_source.connection_string,
                poolclass=StaticPool,
                connect_args={'check_same_thread': False} if 'sqlite' in self.data_source.connection_string else {}
            )
            # Test connection
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info(f"Connected to SQL source: {self.data_source.name}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to {self.data_source.name}: {e}")
            return False
    
    def execute_query(self, query: str, params: Dict = None) -> pd.DataFrame:
        """Execute SQL query"""
        try:
            with self.engine.connect() as conn:
                result = pd.read_sql(text(query), conn, params=params or {})
            return result
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            return pd.DataFrame()
    
    def get_schema(self) -> Dict:
        """Get database schema"""
        try:
            # Get table information
            tables_query = """
                SELECT name FROM sqlite_master 
                WHERE type='table' AND name NOT LIKE 'sqlite_%'
            """ if 'sqlite' in self.data_source.connection_string else """
                SELECT table_name FROM information_schema.tables 
                WHERE table_schema = 'public'
            """
            
            tables_df = self.execute_query(tables_query)
            schema = {"tables": []}
            
            for table_name in tables_df.iloc[:, 0]:
                # Get column information
                columns_query = f"PRAGMA table_info({table_name})" if 'sqlite' in self.data_source.connection_string else f"""
                    SELECT column_name, data_type, is_nullable 
                    FROM information_schema.columns 
                    WHERE table_name = '{table_name}'
                """
                
                columns_df = self.execute_query(columns_query)
                columns = []
                
                if 'sqlite' in self.data_source.connection_string:
                    for _, row in columns_df.iterrows():
                        columns.append({
                            "name": row['name'],
                            "type": row['type'],
                            "nullable": bool(row['notnull'] == 0)
                        })
                else:
                    for _, row in columns_df.iterrows():
                        columns.append({
                            "name": row['column_name'],
                            "type": row['data_type'],
                            "nullable": row['is_nullable'] == 'YES'
                        })
                
                schema["tables"].append({
                    "name": table_name,
                    "columns": columns
                })
            
            return schema
        except Exception as e:
            logger.error(f"Failed to get schema: {e}")
            return {"tables": []}
    
    def close(self):
        """Close connection"""
        if self.engine:
            self.engine.dispose()

class MongoDBConnector(DataSourceConnector):
    """MongoDB connector"""
    
    def __init__(self, data_source: DataSource):
        self.data_source = data_source
        self.client = None
        self.database = None
    
    def connect(self) -> bool:
        """Connect to MongoDB"""
        try:
            self.client = pymongo.MongoClient(self.data_source.connection_string)
            # Extract database name from connection string or use default
            db_name = self.data_source.schema_name or "test"
            self.database = self.client[db_name]
            # Test connection
            self.database.command("ping")
            logger.info(f"Connected to MongoDB source: {self.data_source.name}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to MongoDB {self.data_source.name}: {e}")
            return False
    
    def execute_query(self, query: str, params: Dict = None) -> pd.DataFrame:
        """Execute MongoDB query (aggregation pipeline)"""
        try:
            # Parse query as JSON (aggregation pipeline)
            pipeline = json.loads(query)
            collection_name = params.get('collection') if params else 'default'
            
            collection = self.database[collection_name]
            results = list(collection.aggregate(pipeline))
            
            return pd.DataFrame(results)
        except Exception as e:
            logger.error(f"MongoDB query execution failed: {e}")
            return pd.DataFrame()
    
    def get_schema(self) -> Dict:
        """Get MongoDB schema"""
        try:
            collections = self.database.list_collection_names()
            schema = {"collections": []}
            
            for collection_name in collections:
                collection = self.database[collection_name]
                # Sample a few documents to infer schema
                sample_docs = list(collection.find().limit(10))
                
                if sample_docs:
                    # Infer schema from sample documents
                    fields = set()
                    for doc in sample_docs:
                        fields.update(doc.keys())
                    
                    schema["collections"].append({
                        "name": collection_name,
                        "fields": list(fields)
                    })
            
            return schema
        except Exception as e:
            logger.error(f"Failed to get MongoDB schema: {e}")
            return {"collections": []}
    
    def close(self):
        """Close connection"""
        if self.client:
            self.client.close()

class FileConnector(DataSourceConnector):
    """File-based data connector"""
    
    def __init__(self, data_source: DataSource):
        self.data_source = data_source
        self.base_path = Path(data_source.connection_string)
    
    def connect(self) -> bool:
        """Check if file path exists"""
        return self.base_path.exists()
    
    def execute_query(self, query: str, params: Dict = None) -> pd.DataFrame:
        """Read file data"""
        try:
            file_path = self.base_path / query
            
            if file_path.suffix.lower() == '.csv':
                return pd.read_csv(file_path)
            elif file_path.suffix.lower() in ['.json', '.jsonl']:
                return pd.read_json(file_path, lines=file_path.suffix.lower() == '.jsonl')
            elif file_path.suffix.lower() in ['.xlsx', '.xls']:
                return pd.read_excel(file_path)
            elif file_path.suffix.lower() == '.parquet':
                return pd.read_parquet(file_path)
            else:
                logger.error(f"Unsupported file format: {file_path.suffix}")
                return pd.DataFrame()
        except Exception as e:
            logger.error(f"File read failed: {e}")
            return pd.DataFrame()
    
    def get_schema(self) -> Dict:
        """Get file schema"""
        try:
            files = []
            for file_path in self.base_path.glob("*"):
                if file_path.is_file() and file_path.suffix.lower() in ['.csv', '.json', '.xlsx', '.parquet']:
                    # Try to read first few rows to infer schema
                    try:
                        if file_path.suffix.lower() == '.csv':
                            sample_df = pd.read_csv(file_path, nrows=5)
                        elif file_path.suffix.lower() == '.json':
                            sample_df = pd.read_json(file_path, lines=True, nrows=5)
                        elif file_path.suffix.lower() in ['.xlsx', '.xls']:
                            sample_df = pd.read_excel(file_path, nrows=5)
                        elif file_path.suffix.lower() == '.parquet':
                            sample_df = pd.read_parquet(file_path)
                        
                        columns = [{"name": col, "type": str(dtype)} for col, dtype in sample_df.dtypes.items()]
                        
                        files.append({
                            "name": file_path.name,
                            "path": str(file_path.relative_to(self.base_path)),
                            "columns": columns
                        })
                    except Exception as e:
                        logger.warning(f"Could not read schema for {file_path}: {e}")
            
            return {"files": files}
        except Exception as e:
            logger.error(f"Failed to get file schema: {e}")
            return {"files": []}
    
    def close(self):
        """No connection to close for files"""
        pass

class QueryOptimizer:
    """Query optimizer for cross-source queries"""
    
    def __init__(self):
        self.optimization_rules = []
    
    def optimize_query(self, query: str, sources: List[str]) -> Dict:
        """Optimize query execution plan"""
        # Simple optimization: push filters down to source level
        execution_plan = {
            "steps": [],
            "estimated_cost": 0,
            "optimization_applied": []
        }
        
        # Parse query (simplified - real implementation would use SQL parser)
        if "JOIN" in query.upper():
            execution_plan["steps"].append({
                "type": "cross_source_join",
                "description": "Execute join across multiple sources",
                "sources": sources
            })
            execution_plan["estimated_cost"] += len(sources) * 100
        
        if "WHERE" in query.upper():
            execution_plan["steps"].append({
                "type": "filter_pushdown",
                "description": "Push filters to source level",
                "optimization": "reduce_data_transfer"
            })
            execution_plan["optimization_applied"].append("filter_pushdown")
            execution_plan["estimated_cost"] *= 0.5  # Reduce cost with optimization
        
        return execution_plan

class VirtualizationEngine:
    """Main virtualization engine"""
    
    def __init__(self, config_path: str = "config/virtualization.yaml"):
        self.config_path = config_path
        self.data_sources: Dict[str, DataSource] = {}
        self.connectors: Dict[str, DataSourceConnector] = {}
        self.virtual_tables: Dict[str, VirtualTable] = {}
        self.query_optimizer = QueryOptimizer()
        self.query_cache = {}
        self.load_configuration()
    
    def load_configuration(self):
        """Load virtualization configuration"""
        try:
            if Path(self.config_path).exists():
                with open(self.config_path, 'r') as f:
                    config = yaml.safe_load(f)
                
                # Load data sources
                for source_config in config.get('data_sources', []):
                    data_source = DataSource(**source_config)
                    self.data_sources[data_source.name] = data_source
                
                # Load virtual tables
                for table_config in config.get('virtual_tables', []):
                    virtual_table = VirtualTable(**table_config)
                    self.virtual_tables[virtual_table.name] = virtual_table
                
                logger.info(f"Loaded {len(self.data_sources)} data sources and {len(self.virtual_tables)} virtual tables")
            else:
                logger.warning(f"Configuration file not found: {self.config_path}")
                self._create_sample_config()
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
    
    def _create_sample_config(self):
        """Create sample configuration"""
        sample_config = {
            'data_sources': [
                {
                    'name': 'customers_db',
                    'type': 'sql',
                    'connection_string': 'sqlite:///data/customers.db',
                    'schema_name': 'main'
                },
                {
                    'name': 'orders_files',
                    'type': 'file',
                    'connection_string': 'data/files',
                    'metadata': {'format': 'csv'}
                }
            ],
            'virtual_tables': [
                {
                    'name': 'unified_customers',
                    'source_name': 'customers_db',
                    'source_table': 'customers',
                    'columns': [
                        {'name': 'customer_id', 'type': 'string'},
                        {'name': 'name', 'type': 'string'},
                        {'name': 'email', 'type': 'string'}
                    ]
                }
            ]
        }
        
        Path(self.config_path).parent.mkdir(parents=True, exist_ok=True)
        with open(self.config_path, 'w') as f:
            yaml.dump(sample_config, f, default_flow_style=False)
        
        logger.info(f"Created sample configuration: {self.config_path}")
    
    def connect_all_sources(self):
        """Connect to all configured data sources"""
        for name, data_source in self.data_sources.items():
            connector = self._create_connector(data_source)
            if connector and connector.connect():
                self.connectors[name] = connector
            else:
                logger.error(f"Failed to connect to data source: {name}")
    
    def _create_connector(self, data_source: DataSource) -> Optional[DataSourceConnector]:
        """Create appropriate connector for data source"""
        if data_source.type == 'sql':
            return SQLConnector(data_source)
        elif data_source.type == 'mongodb':
            return MongoDBConnector(data_source)
        elif data_source.type == 'file':
            return FileConnector(data_source)
        else:
            logger.error(f"Unsupported data source type: {data_source.type}")
            return None
    
    def execute_virtual_query(self, query: str, cache_ttl: int = 300) -> pd.DataFrame:
        """Execute query across virtual tables"""
        # Check cache first
        cache_key = hash(query)
        if cache_key in self.query_cache:
            cached_result, timestamp = self.query_cache[cache_key]
            if datetime.now() - timestamp < timedelta(seconds=cache_ttl):
                logger.info("Returning cached result")
                return cached_result
        
        try:
            # Simple query parsing (real implementation would use proper SQL parser)
            result_df = self._execute_simple_query(query)
            
            # Cache result
            self.query_cache[cache_key] = (result_df, datetime.now())
            
            return result_df
        except Exception as e:
            logger.error(f"Query execution failed: {e}")
            return pd.DataFrame()
    
    def _execute_simple_query(self, query: str) -> pd.DataFrame:
        """Execute simple query (demonstration)"""
        # This is a simplified implementation
        # Real implementation would parse SQL and execute across sources
        
        query_upper = query.upper()
        
        if "FROM" in query_upper:
            # Extract table name
            from_index = query_upper.find("FROM") + 4
            table_part = query[from_index:].strip().split()[0]
            
            if table_part in self.virtual_tables:
                virtual_table = self.virtual_tables[table_part]
                connector = self.connectors.get(virtual_table.source_name)
                
                if connector:
                    # Build source query
                    source_query = f"SELECT * FROM {virtual_table.source_table}"
                    
                    # Apply filters if specified in virtual table
                    if virtual_table.filters:
                        conditions = []
                        for field, value in virtual_table.filters.items():
                            conditions.append(f"{field} = '{value}'")
                        if conditions:
                            source_query += " WHERE " + " AND ".join(conditions)
                    
                    result_df = connector.execute_query(source_query)
                    
                    # Apply transformations if specified
                    if virtual_table.transformations:
                        for transform in virtual_table.transformations:
                            if transform['type'] == 'rename_column':
                                result_df = result_df.rename(columns={
                                    transform['from']: transform['to']
                                })
                            elif transform['type'] == 'filter':
                                # Apply additional filters
                                pass
                    
                    return result_df
        
        return pd.DataFrame()
    
    def get_virtual_schema(self) -> Dict:
        """Get schema of all virtual tables"""
        schema = {"virtual_tables": []}
        
        for name, virtual_table in self.virtual_tables.items():
            schema["virtual_tables"].append({
                "name": name,
                "source": virtual_table.source_name,
                "source_table": virtual_table.source_table,
                "columns": virtual_table.columns
            })
        
        return schema
    
    def get_source_schemas(self) -> Dict:
        """Get schemas of all connected sources"""
        schemas = {}
        
        for name, connector in self.connectors.items():
            schemas[name] = connector.get_schema()
        
        return schemas
    
    def close_all_connections(self):
        """Close all connections"""
        for connector in self.connectors.values():
            connector.close()
        self.connectors.clear()

def main():
    """Demonstrate data virtualization"""
    logger.info("Starting Data Virtualization Platform...")
    
    # Initialize virtualization engine
    engine = VirtualizationEngine()
    
    # Connect to all sources
    engine.connect_all_sources()
    
    # Get schemas
    logger.info("Virtual Schema:")
    virtual_schema = engine.get_virtual_schema()
    print(json.dumps(virtual_schema, indent=2))
    
    logger.info("Source Schemas:")
    source_schemas = engine.get_source_schemas()
    print(json.dumps(source_schemas, indent=2))
    
    # Execute sample query
    if engine.virtual_tables:
        table_name = list(engine.virtual_tables.keys())[0]
        sample_query = f"SELECT * FROM {table_name}"
        
        logger.info(f"Executing query: {sample_query}")
        result = engine.execute_virtual_query(sample_query)
        
        if not result.empty:
            logger.info(f"Query returned {len(result)} rows")
            print(result.head())
        else:
            logger.info("Query returned no results")
    
    # Close connections
    engine.close_all_connections()

if __name__ == "__main__":
    main()