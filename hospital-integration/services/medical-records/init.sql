CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS patient_records (
    id           UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    patient_id   UUID NOT NULL UNIQUE,
    patient_name VARCHAR(200),
    dob          DATE,
    gender       CHAR(1),
    blood_type   VARCHAR(5),
    allergies    TEXT,
    created_at   TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS diagnoses (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    visit_id        UUID NOT NULL,
    patient_id      UUID NOT NULL,
    diagnosis_code  VARCHAR(20) NOT NULL,
    diagnosis_name  VARCHAR(300) NOT NULL,
    notes           TEXT,
    doctor_id       UUID,
    created_at      TIMESTAMP DEFAULT NOW()
);

-- Seed
INSERT INTO patient_records (id, patient_id, patient_name, dob, gender)
VALUES
  (uuid_generate_v4(), '11111111-1111-1111-1111-111111111111', 'Budi Santoso', '1985-03-15', 'M'),
  (uuid_generate_v4(), '22222222-2222-2222-2222-222222222222', 'Siti Rahayu', '1992-07-22', 'F')
ON CONFLICT DO NOTHING;
