db = db.getSiblingDB('pharmacy_db');
db.createCollection('drug_inventory');
db.createCollection('dispensing_records');
db.drug_inventory.createIndex({ "code": 1 }, { unique: true });
db.dispensing_records.createIndex({ "visit_id": 1 });
