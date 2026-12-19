-- Run as an administrator on a disposable test database.
CREATE ROLE expandedrec_user LOGIN;
CREATE SCHEMA expandedrec AUTHORIZATION expandedrec_user;
