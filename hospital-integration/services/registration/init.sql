CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS patients (
    id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name        VARCHAR(200) NOT NULL,
    dob         DATE NOT NULL,
    gender      CHAR(1) NOT NULL,
    address     TEXT,
    phone       VARCHAR(20),
    nik         VARCHAR(20) UNIQUE NOT NULL,
    created_at  TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS visits (
    id          UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    patient_id  UUID NOT NULL REFERENCES patients(id),
    complaint   TEXT NOT NULL,
    doctor_id   UUID,
    polyclinic  VARCHAR(100),
    status      VARCHAR(20) DEFAULT 'OPEN',
    created_at  TIMESTAMP DEFAULT NOW()
);

-- Seed sample data
INSERT INTO patients (id, name, dob, gender, address, phone, nik)
VALUES
  ('11111111-1111-1111-1111-111111111111', 'Budi Santoso', '1985-03-15', 'M', 'Jl. Merdeka No.1 Jakarta', '081234567890', '3271011503850001'),
  ('22222222-2222-2222-2222-222222222222', 'Siti Rahayu',  '1992-07-22', 'F', 'Jl. Sudirman No.5 Bandung', '089876543210', '3273012207920002')
ON CONFLICT DO NOTHING;
