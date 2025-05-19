
from mspasspy.db.database import Database
from mspasspy.db.client import DBClient
import argparse
import os
from mspasspy.client import Client

def parse_args():
    parser = argparse.ArgumentParser(description='PWMig test suite setup')
    parser.add_argument('-cs', '--connection-string', 
                       default='mongodb://localhost:27017',
                       help='MongoDB connection string (default: mongodb://localhost:27017)')
    return parser.parse_args()

args = parse_args()
MONGO_URI = args.connection_string    
def main():
    print("start running test.py")
    # print("MONGO_URI in test.py: ", MONGO_URI)
    # MONGO_URI = "mongodb://localhost:27017"

    client = Client()
    dbclient = client.get_database_client()
    # show all databases
    dbclient['pwmigtest'].list_collection_names()
    print('MSPASS_DB_ADDRESS:', os.environ.get('MSPASS_DB_ADDRESS'))
    print('MONGODB_PORT: ', os.environ.get('MONGODB_PORT'))
    print('HOSTNAME: ', os.environ.get('HOSTNAME'))
    # 单节点
    print("Connected to:", dbclient.address)
    # 输出类似：Connected to: ('mongo.example.com', 27017)

    # 如果是集群或多节点
    print("All seed nodes:", dbclient.nodes)
    # 输出类似：All seed nodes: {('mongo1.example.com', 27017), ('mongo2.example.com', 27017)}

    # 如果你需要知道当前 primary：
    if dbclient.is_mongos or dbclient.topology_type.name == 'ReplicaSetWithPrimary':
        print("Primary node is:", dbclient.primary)


if __name__ == "__main__":
    main()
