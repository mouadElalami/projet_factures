-- Base de données : circulation des factures (MySQL / XAMPP, cf. TP5)
DROP DATABASE IF EXISTS gestion_factures;
CREATE DATABASE gestion_factures CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE gestion_factures;

CREATE TABLE fournisseur (
    id_fournisseur    INT PRIMARY KEY,
    raison_sociale    VARCHAR(100) NOT NULL,
    ville             VARCHAR(50),
    secteur           VARCHAR(50),
    delai_contractuel INT            -- délai de paiement en jours (30/45/60)
);

CREATE TABLE acteur (
    id_acteur INT PRIMARY KEY,
    nom       VARCHAR(50),
    prenom    VARCHAR(50),
    role      ENUM('RECEPTION','COMPTABLE','CHEF_SERVICE','DAF','TRESORIER','ARCHIVISTE') NOT NULL,
    service   VARCHAR(50)
);

CREATE TABLE facture (
    id_facture     INT PRIMARY KEY,
    numero_facture VARCHAR(20) UNIQUE NOT NULL,
    id_fournisseur INT NOT NULL,
    service        VARCHAR(50),
    date_emission  DATE,
    date_reception DATETIME,
    date_echeance  DATE,
    montant_ht     DECIMAL(12,2) NULL,   -- quelques NULL volontaires (véracité)
    tva            DECIMAL(4,2),
    montant_ttc    DECIMAL(12,2),
    statut_actuel  VARCHAR(20),
    FOREIGN KEY (id_fournisseur) REFERENCES fournisseur(id_fournisseur)
);

CREATE TABLE historique_statut (
    id_evenement INT PRIMARY KEY,
    id_facture   INT NOT NULL,
    statut       VARCHAR(20) NOT NULL,
    date_statut  DATETIME NOT NULL,
    id_acteur    INT NOT NULL,
    FOREIGN KEY (id_facture) REFERENCES facture(id_facture),
    FOREIGN KEY (id_acteur)  REFERENCES acteur(id_acteur)
);

CREATE TABLE paiement (
    id_paiement   INT PRIMARY KEY,
    id_facture    INT NOT NULL,
    date_paiement DATE,
    montant_paye  DECIMAL(12,2),
    mode_paiement VARCHAR(20),
    FOREIGN KEY (id_facture) REFERENCES facture(id_facture)
);

-- Tables nettoyées (remplies par src/02_dataframes.py, mode overwrite + truncate)
CREATE TABLE facture_propre    LIKE facture;
CREATE TABLE historique_propre LIKE historique_statut;
