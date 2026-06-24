--
-- PostgreSQL database dump
--

\restrict 5IqIX3AkTG8SQDeKR3If9hKaY4KVZdtU91wobelrl5c6LZFhczxXI4TghAyOHxo

-- Dumped from database version 18.3
-- Dumped by pg_dump version 18.3

-- Started on 2026-06-19 11:52:07

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- TOC entry 6 (class 2615 OID 16388)
-- Name: ceps; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA ceps;


--
-- TOC entry 259 (class 1255 OID 16697)
-- Name: prc_maintenance_partitions(); Type: PROCEDURE; Schema: ceps; Owner: -
--

CREATE PROCEDURE ceps.prc_maintenance_partitions()
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_annees INT[] := ARRAY[EXTRACT(YEAR FROM CURRENT_DATE)::INT, EXTRACT(YEAR FROM CURRENT_DATE + INTERVAL '1 year')::INT];
    v_annee INT;
    v_debut_annee TEXT;
    v_fin_annee TEXT;
    v_table_record RECORD;
    v_nom_partition TEXT;
BEGIN
    -- Liste des tables mères à maintenir
    FOR v_table_record IN 
        SELECT tablename FROM pg_tables 
        WHERE schemaname = 'ceps' 
        AND tablename IN ('produit_historique', 'tarif_historique')
    LOOP
        FOREACH v_annee IN ARRAY v_annees
        LOOP
            v_debut_annee := v_annee::TEXT || '-01-01';
            v_fin_annee := (v_annee + 1)::TEXT || '-01-01';
            v_nom_partition := v_table_record.tablename || '_y' || v_annee::TEXT;
            -- Vérification de l'existence de la partition
            IF NOT EXISTS (SELECT 1 FROM pg_class c 
                           JOIN pg_namespace n ON n.oid = c.relnamespace 
                           WHERE n.nspname = 'ceps' AND c.relname = v_nom_partition) THEN
                
                EXECUTE format(
                    'CREATE TABLE ceps.%I PARTITION OF ceps.%I FOR VALUES FROM (%L) TO (%L)',
                    v_nom_partition,
                    v_table_record.tablename,
                    v_debut_annee,
                    v_fin_annee
                );
                
                RAISE NOTICE 'Partition créée : %', v_nom_partition;
            END IF;
        END LOOP;
    END LOOP;
END;
$$;


--
-- TOC entry 261 (class 1255 OID 16621)
-- Name: prc_reconcilier_staging(); Type: PROCEDURE; Schema: ceps; Owner: -
--

CREATE PROCEDURE ceps.prc_reconcilier_staging()
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- =========================================================================
    -- PRODUIT (inchangé)
    -- =========================================================================
    INSERT INTO ceps.produit_historique
        (codecip13, conditionnement, specifique, statut_exception, ref_jo, action_type, en_quarantaine)
    SELECT p.codecip13, s.conditionnement, s.specifique, s.statut_exception, s.ref_jo, 'UPDATE', false
    FROM ceps.produit p
    JOIN ceps.stg_produit s ON p.codecip13 = s.codecip13
    WHERE (p.conditionnement   IS DISTINCT FROM s.conditionnement
        OR p.specifique        IS DISTINCT FROM s.specifique
        OR p.statut_exception  IS DISTINCT FROM s.statut_exception
        OR p.ref_jo            IS DISTINCT FROM s.ref_jo)
      AND NOT EXISTS (
            SELECT 1 FROM ceps.quarantaine_cip q
            WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
      );

    INSERT INTO ceps.produit_historique
        (codecip13, conditionnement, specifique, statut_exception, ref_jo, action_type, en_quarantaine)
    SELECT p.codecip13, p.conditionnement, p.specifique, p.statut_exception, p.ref_jo, 'QUARANTINE', true
    FROM ceps.produit p
    JOIN ceps.stg_produit s ON p.codecip13 = s.codecip13
    WHERE EXISTS (
        SELECT 1 FROM ceps.quarantaine_cip q
        WHERE q.codecip13 = p.codecip13 AND q.date_fin IS NULL
    );

    INSERT INTO ceps.produit_historique
        (codecip13, conditionnement, specifique, statut_exception, ref_jo, action_type, en_quarantaine)
    SELECT s.codecip13, s.conditionnement, s.specifique, s.statut_exception, s.ref_jo, 'INSERT',
           EXISTS (
               SELECT 1 FROM ceps.quarantaine_cip q
               WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
           )
    FROM ceps.stg_produit s
    WHERE NOT EXISTS (
        SELECT 1 FROM ceps.produit p WHERE p.codecip13 = s.codecip13
    );

    MERGE INTO ceps.produit p
    USING (SELECT * FROM ceps.stg_produit st) s
    ON p.codecip13 = s.codecip13
    WHEN MATCHED AND (
        p.conditionnement   IS DISTINCT FROM s.conditionnement OR
        p.specifique        IS DISTINCT FROM s.specifique OR
        p.statut_exception  IS DISTINCT FROM s.statut_exception OR
        p.ref_jo            IS DISTINCT FROM s.ref_jo
    ) THEN UPDATE SET
        conditionnement  = s.conditionnement,
        specifique       = s.specifique,
        statut_exception = s.statut_exception,
        ref_jo           = s.ref_jo
    WHEN NOT MATCHED THEN
        INSERT (codecip13, conditionnement, specifique, statut_exception, ref_jo)
        VALUES (s.codecip13, s.conditionnement, s.specifique, s.statut_exception, s.ref_jo);

    -- =========================================================================
    -- TARIF : cas "dates seules changent" (montants identiques) — inchangé
    -- =========================================================================
    DELETE FROM ceps.tarif_historique th
    USING (
        SELECT t.codecip13, t.date_effet_pfht
        FROM ceps.tarif t
        JOIN ceps.stg_tarif s ON t.codecip13 = s.codecip13 AND t.date_effet_pfht = s.date_effet_pfht
        WHERE t.pfht              IS NOT DISTINCT FROM s.pfht
          AND t.ppttc             IS NOT DISTINCT FROM s.ppttc
          AND t.tauxpriseencharge IS NOT DISTINCT FROM s.tauxpriseencharge
          AND t.tfr               IS NOT DISTINCT FROM s.tfr
          AND t.tarifajuste       IS NOT DISTINCT FROM s.tarifajuste
          AND (t.date_effet_ppttc        IS DISTINCT FROM s.date_effet_ppttc
            OR t.date_opposabilite_ppttc IS DISTINCT FROM s.date_opposabilite_ppttc
            OR t.date_effet_taux         IS DISTINCT FROM s.date_effet_taux)
          AND NOT EXISTS (
                SELECT 1 FROM ceps.quarantaine_cip q
                WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
          )
    ) dc
    JOIN LATERAL (
        SELECT MAX(th2.date_modification) AS dm
        FROM ceps.tarif_historique th2
        WHERE th2.codecip13 = dc.codecip13 AND th2.date_effet_pfht = dc.date_effet_pfht
    ) m ON true
    WHERE th.codecip13 = dc.codecip13
      AND th.date_effet_pfht = dc.date_effet_pfht
      AND th.date_modification = m.dm;

    INSERT INTO ceps.tarif_historique (
        codecip13, idintegration, pfht, ppttc,
        date_effet_pfht, date_effet_ppttc, date_opposabilite_ppttc, date_effet_taux,
        tauxpriseencharge, tfr, tarifajuste, action_type,
        honoraire, motif, ref_jo, conditionnement, specifique,
        date_opposabilite_tfr, date_effet_tarif_ajuste
    )
    SELECT s.codecip13, s.idintegration, s.pfht, s.ppttc,
           s.date_effet_pfht, s.date_effet_ppttc, s.date_opposabilite_ppttc, s.date_effet_taux,
           s.tauxpriseencharge, s.tfr, s.tarifajuste, 'UPDATE',
           s.honoraire, s.motif, s.ref_jo, s.conditionnement, s.specifique,
           s.date_opposabilite_tfr, s.date_effet_tarif_ajuste
    FROM ceps.tarif t
    JOIN ceps.stg_tarif s ON t.codecip13 = s.codecip13 AND t.date_effet_pfht = s.date_effet_pfht
    WHERE t.pfht              IS NOT DISTINCT FROM s.pfht
      AND t.ppttc             IS NOT DISTINCT FROM s.ppttc
      AND t.tauxpriseencharge IS NOT DISTINCT FROM s.tauxpriseencharge
      AND t.tfr               IS NOT DISTINCT FROM s.tfr
      AND t.tarifajuste       IS NOT DISTINCT FROM s.tarifajuste
      AND (t.date_effet_ppttc        IS DISTINCT FROM s.date_effet_ppttc
        OR t.date_opposabilite_ppttc IS DISTINCT FROM s.date_opposabilite_ppttc
        OR t.date_effet_taux         IS DISTINCT FROM s.date_effet_taux)
      AND NOT EXISTS (
            SELECT 1 FROM ceps.quarantaine_cip q
            WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
      );

    -- =========================================================================
    -- TARIF : changement de MONTANTS — inchangé
    -- =========================================================================
    INSERT INTO ceps.tarif_historique (
        codecip13, idintegration, pfht, ppttc,
        date_effet_pfht, date_effet_ppttc, date_opposabilite_ppttc, date_effet_taux,
        tauxpriseencharge, tfr, tarifajuste, action_type,
        honoraire, motif, ref_jo, conditionnement, specifique,
        date_opposabilite_tfr, date_effet_tarif_ajuste
    )
    SELECT t.codecip13, t.idintegration, t.pfht, t.ppttc,
           t.date_effet_pfht, t.date_effet_ppttc, t.date_opposabilite_ppttc, t.date_effet_taux,
           t.tauxpriseencharge, t.tfr, t.tarifajuste, 'UPDATE',
           t.honoraire, t.motif, t.ref_jo, t.conditionnement, t.specifique,
           t.date_opposabilite_tfr, t.date_effet_tarif_ajuste
    FROM ceps.tarif t
    JOIN ceps.stg_tarif s ON t.codecip13 = s.codecip13
                         AND t.date_effet_pfht = s.date_effet_pfht
    WHERE (t.pfht                    IS DISTINCT FROM s.pfht
        OR t.ppttc                   IS DISTINCT FROM s.ppttc
        OR t.date_effet_ppttc        IS DISTINCT FROM s.date_effet_ppttc
        OR t.date_opposabilite_ppttc IS DISTINCT FROM s.date_opposabilite_ppttc
        OR t.date_effet_taux         IS DISTINCT FROM s.date_effet_taux
        OR t.tauxpriseencharge       IS DISTINCT FROM s.tauxpriseencharge
        OR t.tfr                     IS DISTINCT FROM s.tfr
        OR t.tarifajuste             IS DISTINCT FROM s.tarifajuste)
      AND NOT EXISTS (
            SELECT 1 FROM ceps.quarantaine_cip q
            WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
      );

    INSERT INTO ceps.tarif_historique (
        codecip13, idintegration, pfht, ppttc,
        date_effet_pfht, date_effet_ppttc, date_opposabilite_ppttc, date_effet_taux,
        tauxpriseencharge, tfr, tarifajuste, action_type,
        honoraire, motif, ref_jo, conditionnement, specifique,
        date_opposabilite_tfr, date_effet_tarif_ajuste
    )
    SELECT s.codecip13, s.idintegration, s.pfht, s.ppttc,
           s.date_effet_pfht, s.date_effet_ppttc, s.date_opposabilite_ppttc, s.date_effet_taux,
           s.tauxpriseencharge, s.tfr, s.tarifajuste, 'INSERT',
           s.honoraire, s.motif, s.ref_jo, s.conditionnement, s.specifique,
           s.date_opposabilite_tfr, s.date_effet_tarif_ajuste
    FROM ceps.stg_tarif s
    WHERE NOT EXISTS (
        SELECT 1 FROM ceps.tarif t
        WHERE t.codecip13 = s.codecip13 AND t.date_effet_pfht = s.date_effet_pfht
    )
    AND NOT EXISTS (
        SELECT 1 FROM ceps.quarantaine_cip q
        WHERE q.codecip13 = s.codecip13 AND q.date_fin IS NULL
    );

    -- ===== MERGE TARIF : nouvelles colonnes honoraire/motif/ref_jo + dates TFR/tarif ajusté =====
    MERGE INTO ceps.tarif t
    USING (SELECT * FROM ceps.stg_tarif st) s
    ON t.codecip13 = s.codecip13 AND t.date_effet_pfht = s.date_effet_pfht
    -- honoraire / conditionnement / specifique NE figurent PAS dans la condition de
    -- déclenchement : ce sont des attributs « point-in-time » gelés (cf. UPDATE SET via
    -- COALESCE). Un changement portant uniquement sur eux ne doit ni mettre à jour la
    -- ligne courante ni générer d'historique (la référence ne crée pas de nouvelle ligne
    -- de prix pour un simple changement d'honoraire/conditionnement).
    WHEN MATCHED AND (
        t.pfht                    IS DISTINCT FROM s.pfht OR
        t.ppttc                   IS DISTINCT FROM s.ppttc OR
        t.date_effet_ppttc        IS DISTINCT FROM s.date_effet_ppttc OR
        t.date_opposabilite_ppttc IS DISTINCT FROM s.date_opposabilite_ppttc OR
        t.date_effet_taux         IS DISTINCT FROM s.date_effet_taux OR
        t.tauxpriseencharge       IS DISTINCT FROM s.tauxpriseencharge OR
        t.tfr                     IS DISTINCT FROM s.tfr OR
        t.tarifajuste             IS DISTINCT FROM s.tarifajuste OR
        t.date_opposabilite_tfr   IS DISTINCT FROM s.date_opposabilite_tfr OR
        t.date_effet_tarif_ajuste IS DISTINCT FROM s.date_effet_tarif_ajuste
    ) THEN UPDATE SET
        idintegration           = s.idintegration,
        pfht                    = s.pfht,
        ppttc                   = s.ppttc,
        date_effet_ppttc        = s.date_effet_ppttc,
        date_opposabilite_ppttc = s.date_opposabilite_ppttc,
        date_effet_taux         = s.date_effet_taux,
        tauxpriseencharge       = s.tauxpriseencharge,
        tfr                     = s.tfr,
        tarifajuste             = s.tarifajuste,
        date_opposabilite_tfr   = s.date_opposabilite_tfr,
        date_effet_tarif_ajuste = s.date_effet_tarif_ajuste,
        -- Attributs point-in-time : on conserve la PREMIÈRE valeur vue (ingestion
        -- chronologique = la plus ancienne), au lieu de l'écraser par l'état courant.
        honoraire               = COALESCE(t.honoraire,       s.honoraire),
        conditionnement         = COALESCE(t.conditionnement, s.conditionnement),
        specifique              = COALESCE(t.specifique,      s.specifique),
        motif                   = COALESCE(s.motif,  t.motif),
        ref_jo                  = COALESCE(s.ref_jo, t.ref_jo)
    WHEN NOT MATCHED THEN
        INSERT (
            codecip13, idintegration, pfht, ppttc,
            date_effet_pfht, date_effet_ppttc, date_opposabilite_ppttc, date_effet_taux,
            tauxpriseencharge, tfr, tarifajuste,
            honoraire, motif, ref_jo, date_opposabilite_tfr, date_effet_tarif_ajuste,
            conditionnement, specifique
        )
        VALUES (
            s.codecip13, s.idintegration, s.pfht, s.ppttc,
            s.date_effet_pfht, s.date_effet_ppttc, s.date_opposabilite_ppttc, s.date_effet_taux,
            s.tauxpriseencharge, s.tfr, s.tarifajuste,
            s.honoraire, s.motif, s.ref_jo, s.date_opposabilite_tfr, s.date_effet_tarif_ajuste,
            s.conditionnement, s.specifique
        );

    TRUNCATE TABLE ceps.stg_produit;
    TRUNCATE TABLE ceps.stg_tarif;
END;
$$;


--
-- TOC entry 260 (class 1255 OID 16439)
-- Name: purgedonneesanciennes(); Type: PROCEDURE; Schema: ceps; Owner: -
--

CREATE PROCEDURE ceps.purgedonneesanciennes()
    LANGUAGE plpgsql
    AS $$
BEGIN
    -- ceps.tarif n'est plus purgé : un tarif actif peut avoir une
    -- date_opposabilite_ppttc ancienne sans être obsolète.
    -- Seul l'historique (versions remplacées) est purgé après 37 mois.
    DELETE FROM ceps.tarif_historique
    WHERE date_modification < CURRENT_DATE - INTERVAL '37 months';
END;
$$;


SET default_table_access_method = heap;

--
-- TOC entry 244 (class 1259 OID 18029)
-- Name: drom_reglementation; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.drom_reglementation (
    code_departement character varying(3) NOT NULL,
    nom_departement character varying(50) NOT NULL,
    coefficient_majoration numeric(5,4) NOT NULL,
    taux_tva_remboursable numeric(4,2) NOT NULL,
    delai_grossiste_jours integer DEFAULT 60 NOT NULL,
    delai_officine_jours integer DEFAULT 30 NOT NULL,
    decalage_total_jo_jours integer GENERATED ALWAYS AS ((delai_grossiste_jours + delai_officine_jours)) STORED,
    CONSTRAINT chk_coef CHECK ((coefficient_majoration >= 1.0000)),
    CONSTRAINT chk_tva CHECK (((taux_tva_remboursable >= 0.00) AND (taux_tva_remboursable <= 100.00)))
);


--
-- =========================================================================
-- SEED DE RÉFÉRENCE DROM — DONNÉES FIXES, À CONSERVER IMPÉRATIVEMENT
-- =========================================================================
-- Réglementation par territoire d'outre-mer : coefficient de majoration +
-- taux de TVA remboursable + délais (grossistes 60 j, officines 30 j ->
-- décalage total 90 j, calculé). decalage_total_jo_jours est GÉNÉRÉE, donc
-- non insérée.
--
-- Ces données sont FIXES et nécessaires à l'export DROM (vue
-- v_referentiel_produit_drom). Elles sont recréées à chaque (ré)application
-- du schéma : init_db.py --force fait DROP SCHEMA puis réapplique ce fichier ;
-- la table est donc fraîche et ce simple INSERT la repeuple intégralement.
--
-- NB : INSERT simple (et non ON CONFLICT) car, dans ce fichier de type pg_dump,
-- la clé primaire de drom_reglementation est ajoutée plus bas (ALTER TABLE),
-- APRÈS cet INSERT — un ON CONFLICT échouerait faute de contrainte existante.
--
-- /!\ MAINTENANCE : si ce fichier est un jour régénéré via `pg_dump`, faire
--     un dump AVEC données pour la table drom_reglementation, ou ré-ajouter
--     ce bloc manuellement (un `pg_dump --schema-only` l'omettrait).
--

INSERT INTO ceps.drom_reglementation
    (code_departement, nom_departement, coefficient_majoration,
     taux_tva_remboursable, delai_grossiste_jours, delai_officine_jours)
VALUES
    ('971', 'Guadeloupe', 1.3230, 2.10, 60, 30),
    ('972', 'Martinique', 1.3230, 2.10, 60, 30),
    ('973', 'Guyane',     1.3400, 0.00, 60, 30),
    ('974', 'La Réunion', 1.2640, 2.10, 60, 30),
    ('976', 'Mayotte',    1.3600, 0.00, 60, 30);


--
-- TOC entry 222 (class 1259 OID 16396)
-- Name: integrationfichier; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.integrationfichier (
    idintegration integer NOT NULL,
    referencefichier character varying(255) NOT NULL,
    dateintegration timestamp without time zone DEFAULT CURRENT_TIMESTAMP,
    debut_traitement timestamp without time zone,
    fin_traitement timestamp without time zone
);


--
-- TOC entry 221 (class 1259 OID 16395)
-- Name: integrationfichier_idintegration_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.integrationfichier ALTER COLUMN idintegration ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.integrationfichier_idintegration_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 220 (class 1259 OID 16389)
-- Name: produit; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.produit (
    codecip13 character varying(13) NOT NULL,
    conditionnement boolean,
    specifique boolean,
    statut_exception boolean,
    ref_jo character varying(20),
    CONSTRAINT chk_produit_codecip13_format CHECK (((codecip13)::text ~ '^[0-9]{7,13}$'::text))
);


--
-- TOC entry 228 (class 1259 OID 16623)
-- Name: produit_historique; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.produit_historique (
    id_historique integer NOT NULL,
    codecip13 character varying(13),
    conditionnement boolean,
    specifique boolean,
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    action_type character varying(10),
    statut_exception boolean,
    ref_jo character varying(20),
    en_quarantaine boolean DEFAULT false
)
PARTITION BY RANGE (date_modification);


--
-- TOC entry 231 (class 1259 OID 16647)
-- Name: produit_historique_default; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.produit_historique_default (
    id_historique integer CONSTRAINT produit_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    conditionnement boolean,
    specifique boolean,
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT produit_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    statut_exception boolean,
    ref_jo character varying(20),
    en_quarantaine boolean DEFAULT false
);


--
-- TOC entry 227 (class 1259 OID 16622)
-- Name: produit_historique_id_historique_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.produit_historique ALTER COLUMN id_historique ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.produit_historique_id_historique_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 229 (class 1259 OID 16631)
-- Name: produit_historique_y2026; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.produit_historique_y2026 (
    id_historique integer CONSTRAINT produit_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    conditionnement boolean,
    specifique boolean,
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT produit_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    statut_exception boolean,
    ref_jo character varying(20),
    en_quarantaine boolean DEFAULT false
);


--
-- TOC entry 230 (class 1259 OID 16639)
-- Name: produit_historique_y2027; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.produit_historique_y2027 (
    id_historique integer CONSTRAINT produit_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    conditionnement boolean,
    specifique boolean,
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT produit_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    statut_exception boolean,
    ref_jo character varying(20),
    en_quarantaine boolean DEFAULT false
);


--
-- TOC entry 241 (class 1259 OID 17118)
-- Name: quarantaine_cip; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.quarantaine_cip (
    id_quarantaine integer NOT NULL,
    codecip13 character varying(13) NOT NULL,
    motif text NOT NULL,
    date_debut timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    date_fin timestamp without time zone,
    commentaire text,
    raison text
);


--
-- TOC entry 5200 (class 0 OID 0)
-- Dependencies: 241
-- Name: COLUMN quarantaine_cip.date_fin; Type: COMMENT; Schema: ceps; Owner: -
--

COMMENT ON COLUMN ceps.quarantaine_cip.date_fin IS 'NULL = encore en quarantaine. Renseigner cette colonne pour lever la quarantaine.';


--
-- TOC entry 240 (class 1259 OID 17117)
-- Name: quarantaine_cip_id_quarantaine_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.quarantaine_cip ALTER COLUMN id_quarantaine ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.quarantaine_cip_id_quarantaine_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 238 (class 1259 OID 16699)
-- Name: rejetintegration; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.rejetintegration (
    idrejet integer NOT NULL,
    idintegration integer,
    nomfichier character varying(255) NOT NULL,
    code_erreur character varying(50) NOT NULL,
    motif text,
    payload_brut jsonb NOT NULL
);


--
-- TOC entry 237 (class 1259 OID 16698)
-- Name: rejetintegration_idrejet_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.rejetintegration ALTER COLUMN idrejet ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.rejetintegration_idrejet_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 225 (class 1259 OID 16611)
-- Name: stg_produit; Type: TABLE; Schema: ceps; Owner: -
--

CREATE UNLOGGED TABLE ceps.stg_produit (
    codecip13 character varying(13) NOT NULL,
    conditionnement boolean,
    specifique boolean,
    statut_exception boolean,
    ref_jo character varying(20),
    CONSTRAINT chk_stg_produit_codecip13_format CHECK (((codecip13)::text ~ '^[0-9]{7,13}$'::text))
);


--
-- TOC entry 226 (class 1259 OID 16617)
-- Name: stg_tarif; Type: TABLE; Schema: ceps; Owner: -
--

CREATE UNLOGGED TABLE ceps.stg_tarif (
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date,
    conditionnement boolean,
    specifique boolean,
    CONSTRAINT chk_stg_tarif_codecip13_format CHECK (((codecip13 IS NULL) OR ((codecip13)::text ~ '^[0-9]{7,13}$'::text))),
    CONSTRAINT chk_stg_tarif_montants_positifs CHECK ((((pfht IS NULL) OR (pfht >= (0)::numeric)) AND ((ppttc IS NULL) OR (ppttc >= (0)::numeric)) AND ((tfr IS NULL) OR (tfr >= (0)::numeric)) AND ((tarifajuste IS NULL) OR (tarifajuste >= (0)::numeric)))),
    CONSTRAINT chk_stg_tarif_taux_prise_en_charge CHECK (((tauxpriseencharge IS NULL) OR ((tauxpriseencharge >= (0)::numeric) AND (tauxpriseencharge <= (100)::numeric))))
);


--
-- TOC entry 224 (class 1259 OID 16405)
-- Name: tarif; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.tarif (
    idtarif integer NOT NULL,
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date,
    conditionnement boolean,
    specifique boolean,
    CONSTRAINT chk_tarif_codecip13_format CHECK (((codecip13 IS NULL) OR ((codecip13)::text ~ '^[0-9]{7,13}$'::text))),
    CONSTRAINT chk_tarif_montants_positifs CHECK ((((pfht IS NULL) OR (pfht >= (0)::numeric)) AND ((ppttc IS NULL) OR (ppttc >= (0)::numeric)) AND ((tfr IS NULL) OR (tfr >= (0)::numeric)) AND ((tarifajuste IS NULL) OR (tarifajuste >= (0)::numeric)))),
    CONSTRAINT chk_tarif_taux_prise_en_charge CHECK (((tauxpriseencharge IS NULL) OR ((tauxpriseencharge >= (0)::numeric) AND (tauxpriseencharge <= (100)::numeric))))
);


--
-- TOC entry 233 (class 1259 OID 16660)
-- Name: tarif_historique; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.tarif_historique (
    id_historique integer NOT NULL,
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    action_type character varying(10),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    conditionnement boolean,
    specifique boolean,
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date
)
PARTITION BY RANGE (date_modification);


--
-- TOC entry 236 (class 1259 OID 16684)
-- Name: tarif_historique_default; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.tarif_historique_default (
    id_historique integer CONSTRAINT tarif_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT tarif_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    conditionnement boolean,
    specifique boolean,
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date
);


--
-- TOC entry 232 (class 1259 OID 16659)
-- Name: tarif_historique_id_historique_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.tarif_historique ALTER COLUMN id_historique ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.tarif_historique_id_historique_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 234 (class 1259 OID 16668)
-- Name: tarif_historique_y2026; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.tarif_historique_y2026 (
    id_historique integer CONSTRAINT tarif_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT tarif_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    conditionnement boolean,
    specifique boolean,
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date
);


--
-- TOC entry 235 (class 1259 OID 16676)
-- Name: tarif_historique_y2027; Type: TABLE; Schema: ceps; Owner: -
--

CREATE TABLE ceps.tarif_historique_y2027 (
    id_historique integer CONSTRAINT tarif_historique_id_historique_not_null NOT NULL,
    codecip13 character varying(13),
    idintegration integer,
    pfht numeric(10,2),
    ppttc numeric(10,2),
    tauxpriseencharge numeric(5,2),
    tfr numeric(10,2),
    tarifajuste numeric(10,2),
    date_modification timestamp without time zone DEFAULT CURRENT_TIMESTAMP CONSTRAINT tarif_historique_date_modification_not_null NOT NULL,
    action_type character varying(10),
    date_effet_pfht date,
    date_effet_ppttc date,
    date_opposabilite_ppttc date,
    date_effet_taux date,
    honoraire numeric(10,2),
    motif text,
    ref_jo character varying(20),
    conditionnement boolean,
    specifique boolean,
    date_opposabilite_tfr date,
    date_effet_tarif_ajuste date
);


--
-- TOC entry 223 (class 1259 OID 16404)
-- Name: tarif_idtarif_seq; Type: SEQUENCE; Schema: ceps; Owner: -
--

ALTER TABLE ceps.tarif ALTER COLUMN idtarif ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME ceps.tarif_idtarif_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- TOC entry 243 (class 1259 OID 18016)
-- Name: v_etat_pipeline_global; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_etat_pipeline_global AS
 WITH dernieres_integrations AS (
         SELECT count(*) AS nb_fichiers_total,
            count(*) FILTER (WHERE (integrationfichier.fin_traitement IS NOT NULL)) AS nb_fichiers_termines,
            count(*) FILTER (WHERE ((integrationfichier.fin_traitement IS NULL) AND (integrationfichier.debut_traitement IS NOT NULL))) AS nb_fichiers_en_cours,
            count(*) FILTER (WHERE (integrationfichier.debut_traitement IS NULL)) AS nb_fichiers_non_commences,
            max(integrationfichier.dateintegration) AS derniere_integration,
            max(integrationfichier.fin_traitement) AS derniere_fin_traitement,
            avg(EXTRACT(epoch FROM (integrationfichier.fin_traitement - integrationfichier.debut_traitement))) FILTER (WHERE ((integrationfichier.fin_traitement IS NOT NULL) AND (integrationfichier.debut_traitement IS NOT NULL))) AS duree_moyenne_secondes
           FROM ceps.integrationfichier
        ), rejets AS (
         SELECT count(*) AS nb_rejets_total,
            count(*) FILTER (WHERE ((rejetintegration.code_erreur)::text = 'ERR_CIP_MISSING'::text)) AS nb_rejets_cip_manquant,
            count(*) FILTER (WHERE ((rejetintegration.code_erreur)::text = 'ERR_PYDANTIC'::text)) AS nb_rejets_validation,
            count(*) FILTER (WHERE ((rejetintegration.code_erreur)::text = 'ERR_FILE_PARSE'::text)) AS nb_rejets_fichier
           FROM ceps.rejetintegration
        ), quarantaine AS (
         SELECT count(*) AS nb_quarantaines_actives
           FROM ceps.quarantaine_cip
          WHERE (quarantaine_cip.date_fin IS NULL)
        )
 SELECT i.nb_fichiers_total,
    i.nb_fichiers_termines,
    i.nb_fichiers_en_cours,
    i.nb_fichiers_non_commences,
    i.derniere_integration,
    i.derniere_fin_traitement,
    round(i.duree_moyenne_secondes, 2) AS duree_moyenne_secondes,
    r.nb_rejets_total,
    r.nb_rejets_cip_manquant,
    r.nb_rejets_validation,
    r.nb_rejets_fichier,
    q.nb_quarantaines_actives,
    ( SELECT count(*) AS count
           FROM ceps.produit) AS nb_produits_actifs,
    ( SELECT count(*) AS count
           FROM ceps.tarif) AS nb_tarifs_actifs
   FROM ((dernieres_integrations i
     CROSS JOIN rejets r)
     CROSS JOIN quarantaine q);


--
-- TOC entry 239 (class 1259 OID 17105)
-- Name: v_integrationfichier; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_integrationfichier AS
 SELECT idintegration,
    referencefichier,
    dateintegration,
    debut_traitement,
    fin_traitement,
    (fin_traitement - debut_traitement) AS duree_traitement,
    EXTRACT(epoch FROM (fin_traitement - debut_traitement)) AS duree_secondes
   FROM ceps.integrationfichier;


--
-- TOC entry 242 (class 1259 OID 17189)
-- Name: v_quarantaine_active; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_quarantaine_active AS
 SELECT id_quarantaine,
    codecip13,
    date_debut,
    motif
   FROM ceps.quarantaine_cip
  WHERE (date_fin IS NULL);


--
-- TOC entry 245 (class 1259 OID 26396)
-- Name: v_tarifs_actuels; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_tarifs_actuels AS
 SELECT DISTINCT ON (codecip13) idtarif,
    codecip13,
    idintegration,
    pfht,
    ppttc,
    date_effet_pfht,
    date_effet_ppttc,
    date_opposabilite_ppttc,
    date_effet_taux,
    tauxpriseencharge,
    tfr,
    tarifajuste
   FROM ceps.tarif
  ORDER BY codecip13,
        CASE
            WHEN (((date_opposabilite_ppttc IS NULL) OR (date_opposabilite_ppttc > CURRENT_DATE)) AND (date_effet_pfht <= CURRENT_DATE)) THEN 1
            WHEN (((date_opposabilite_ppttc IS NULL) OR (date_opposabilite_ppttc > CURRENT_DATE)) AND (date_effet_pfht > CURRENT_DATE)) THEN 2
            ELSE 3
        END,
        CASE
            WHEN (((date_opposabilite_ppttc IS NULL) OR (date_opposabilite_ppttc > CURRENT_DATE)) AND (date_effet_pfht <= CURRENT_DATE)) THEN date_effet_pfht
            ELSE NULL::date
        END DESC NULLS LAST,
        CASE
            WHEN (((date_opposabilite_ppttc IS NULL) OR (date_opposabilite_ppttc > CURRENT_DATE)) AND (date_effet_pfht > CURRENT_DATE)) THEN date_effet_pfht
            ELSE NULL::date
        END, date_effet_pfht DESC NULLS LAST;


--
-- TOC entry 246 (class 1259 OID 26401)
-- Name: v_produit_actuel_enrichis; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_produit_actuel_enrichis AS
 SELECT p.codecip13,
    p.conditionnement,
    p.specifique,
    p.statut_exception,
    p.ref_jo,
    (q.codecip13 IS NOT NULL) AS en_quarantaine_active,
    q.date_debut AS date_debut_quarantaine,
    q.motif AS motif_quarantaine,
    t.idtarif,
    t.idintegration AS idintegration_tarif,
    t.pfht,
    t.ppttc,
    t.tauxpriseencharge,
    t.tfr,
    t.tarifajuste,
    t.date_effet_pfht,
    t.date_effet_ppttc,
    t.date_opposabilite_ppttc,
    t.date_effet_taux,
        CASE
            WHEN (t.codecip13 IS NULL) THEN 'SANS_TARIF'::text
            WHEN (q.codecip13 IS NOT NULL) THEN 'QUARANTAINE'::text
            ELSE 'OK'::text
        END AS statut_operatoire
   FROM ((ceps.produit p
     LEFT JOIN ceps.v_quarantaine_active q ON (((q.codecip13)::text = (p.codecip13)::text)))
     LEFT JOIN ceps.v_tarifs_actuels t ON (((t.codecip13)::text = (p.codecip13)::text)));


--
-- TOC entry 247 (class 1259 OID 26407)
-- Name: v_referentiel_produit_drom; Type: VIEW; Schema: ceps; Owner: -
--

CREATE VIEW ceps.v_referentiel_produit_drom AS
 WITH t_evolution_prix AS (
         SELECT t.codecip13,
            t.ppttc AS ppttc_actuel,
            t.tfr AS tfr_actuel,
            t.date_effet_ppttc,
            t.date_opposabilite_ppttc,
            lag(t.ppttc) OVER (PARTITION BY t.codecip13 ORDER BY t.date_effet_ppttc) AS ppttc_precedent
           FROM ceps.tarif t
        )
 SELECT p.codecip13,
    p.conditionnement,
    p.specifique,
    p.statut_exception,
    p.ref_jo,
    reg.code_departement,
    reg.nom_departement,
    reg.coefficient_majoration,
    reg.taux_tva_remboursable AS taux_tva_locale,
    ep.ppttc_actuel AS ppttc_metropole,
    round((ep.ppttc_actuel * reg.coefficient_majoration), 2) AS ppttc_drom,
    ep.tfr_actuel AS tfr_metropole,
    round((ep.tfr_actuel * reg.coefficient_majoration), 2) AS tfr_drom,
    ep.date_effet_ppttc AS date_effet_metropole,
    reg.delai_grossiste_jours,
    reg.delai_officine_jours,
    reg.decalage_total_jo_jours,
        CASE
            WHEN (ep.ppttc_actuel < ep.ppttc_precedent) THEN ((ep.date_effet_ppttc + ((reg.decalage_total_jo_jours || ' days'::text))::interval))::date
            ELSE ep.date_opposabilite_ppttc
        END AS date_opposabilite_drom
   FROM (((ceps.produit p
     JOIN ceps.v_tarifs_actuels v ON (((p.codecip13)::text = (v.codecip13)::text)))
     JOIN t_evolution_prix ep ON ((((v.codecip13)::text = (ep.codecip13)::text) AND (v.date_effet_pfht = ep.date_effet_ppttc))))
     CROSS JOIN ceps.drom_reglementation reg);


--
-- TOC entry 4951 (class 0 OID 0)
-- Name: produit_historique_default; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique ATTACH PARTITION ceps.produit_historique_default DEFAULT;


--
-- TOC entry 4949 (class 0 OID 0)
-- Name: produit_historique_y2026; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique ATTACH PARTITION ceps.produit_historique_y2026 FOR VALUES FROM ('2026-01-01 00:00:00') TO ('2027-01-01 00:00:00');


--
-- TOC entry 4950 (class 0 OID 0)
-- Name: produit_historique_y2027; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique ATTACH PARTITION ceps.produit_historique_y2027 FOR VALUES FROM ('2027-01-01 00:00:00') TO ('2028-01-01 00:00:00');


--
-- TOC entry 4954 (class 0 OID 0)
-- Name: tarif_historique_default; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique ATTACH PARTITION ceps.tarif_historique_default DEFAULT;


--
-- TOC entry 4952 (class 0 OID 0)
-- Name: tarif_historique_y2026; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique ATTACH PARTITION ceps.tarif_historique_y2026 FOR VALUES FROM ('2026-01-01 00:00:00') TO ('2027-01-01 00:00:00');


--
-- TOC entry 4953 (class 0 OID 0)
-- Name: tarif_historique_y2027; Type: TABLE ATTACH; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique ATTACH PARTITION ceps.tarif_historique_y2027 FOR VALUES FROM ('2027-01-01 00:00:00') TO ('2028-01-01 00:00:00');


--
-- TOC entry 5026 (class 2606 OID 18044)
-- Name: drom_reglementation drom_reglementation_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.drom_reglementation
    ADD CONSTRAINT drom_reglementation_pkey PRIMARY KEY (code_departement);


--
-- TOC entry 4985 (class 2606 OID 16403)
-- Name: integrationfichier integrationfichier_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.integrationfichier
    ADD CONSTRAINT integrationfichier_pkey PRIMARY KEY (idintegration);


--
-- TOC entry 4997 (class 2606 OID 16630)
-- Name: produit_historique produit_historique_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique
    ADD CONSTRAINT produit_historique_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5006 (class 2606 OID 16652)
-- Name: produit_historique_default produit_historique_default_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique_default
    ADD CONSTRAINT produit_historique_default_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5000 (class 2606 OID 16636)
-- Name: produit_historique_y2026 produit_historique_y2026_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique_y2026
    ADD CONSTRAINT produit_historique_y2026_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5003 (class 2606 OID 16644)
-- Name: produit_historique_y2027 produit_historique_y2027_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit_historique_y2027
    ADD CONSTRAINT produit_historique_y2027_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 4983 (class 2606 OID 16394)
-- Name: produit produit_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.produit
    ADD CONSTRAINT produit_pkey PRIMARY KEY (codecip13);


--
-- TOC entry 5024 (class 2606 OID 17129)
-- Name: quarantaine_cip quarantaine_cip_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.quarantaine_cip
    ADD CONSTRAINT quarantaine_cip_pkey PRIMARY KEY (id_quarantaine);


--
-- TOC entry 5021 (class 2606 OID 16709)
-- Name: rejetintegration rejetintegration_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.rejetintegration
    ADD CONSTRAINT rejetintegration_pkey PRIMARY KEY (idrejet);


--
-- TOC entry 5009 (class 2606 OID 16667)
-- Name: tarif_historique tarif_historique_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique
    ADD CONSTRAINT tarif_historique_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5018 (class 2606 OID 16689)
-- Name: tarif_historique_default tarif_historique_default_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique_default
    ADD CONSTRAINT tarif_historique_default_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5012 (class 2606 OID 16673)
-- Name: tarif_historique_y2026 tarif_historique_y2026_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique_y2026
    ADD CONSTRAINT tarif_historique_y2026_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 5015 (class 2606 OID 16681)
-- Name: tarif_historique_y2027 tarif_historique_y2027_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif_historique_y2027
    ADD CONSTRAINT tarif_historique_y2027_pkey PRIMARY KEY (id_historique, date_modification);


--
-- TOC entry 4990 (class 2606 OID 16410)
-- Name: tarif tarif_pkey; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif
    ADD CONSTRAINT tarif_pkey PRIMARY KEY (idtarif);


--
-- TOC entry 4993 (class 2606 OID 17621)
-- Name: stg_produit uq_stg_produit_codecip13; Type: CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.stg_produit
    ADD CONSTRAINT uq_stg_produit_codecip13 UNIQUE (codecip13);


--
-- TOC entry 4995 (class 1259 OID 16655)
-- Name: idx_produit_hist_cip; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_produit_hist_cip ON ONLY ceps.produit_historique USING btree (codecip13);


--
-- TOC entry 5022 (class 1259 OID 17527)
-- Name: idx_quarantaine_active_unique; Type: INDEX; Schema: ceps; Owner: -
--

CREATE UNIQUE INDEX idx_quarantaine_active_unique ON ceps.quarantaine_cip USING btree (codecip13) WHERE (date_fin IS NULL);


--
-- TOC entry 5019 (class 1259 OID 16715)
-- Name: idx_rejetintegration_payload; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_rejetintegration_payload ON ceps.rejetintegration USING gin (payload_brut);


--
-- TOC entry 4991 (class 1259 OID 28204)
-- Name: idx_stg_produit_cip; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_stg_produit_cip ON ceps.stg_produit USING btree (codecip13);


--
-- TOC entry 4994 (class 1259 OID 28205)
-- Name: idx_stg_tarif_cip_date; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_stg_tarif_cip_date ON ceps.stg_tarif USING btree (codecip13, date_effet_pfht);


--
-- TOC entry 4986 (class 1259 OID 17242)
-- Name: idx_tarif_cip; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_tarif_cip ON ceps.tarif USING btree (codecip13);


--
-- TOC entry 4987 (class 1259 OID 17369)
-- Name: idx_tarif_cip_date_effet_desc; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_tarif_cip_date_effet_desc ON ceps.tarif USING btree (codecip13, date_effet_pfht DESC NULLS LAST);


--
-- TOC entry 4988 (class 1259 OID 17243)
-- Name: idx_tarif_date_effet; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_tarif_date_effet ON ceps.tarif USING btree (date_effet_pfht);


--
-- TOC entry 5007 (class 1259 OID 16692)
-- Name: idx_tarif_hist_cip; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX idx_tarif_hist_cip ON ONLY ceps.tarif_historique USING btree (codecip13);


--
-- TOC entry 5004 (class 1259 OID 16658)
-- Name: produit_historique_default_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX produit_historique_default_codecip13_idx ON ceps.produit_historique_default USING btree (codecip13);


--
-- TOC entry 4998 (class 1259 OID 16656)
-- Name: produit_historique_y2026_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX produit_historique_y2026_codecip13_idx ON ceps.produit_historique_y2026 USING btree (codecip13);


--
-- TOC entry 5001 (class 1259 OID 16657)
-- Name: produit_historique_y2027_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX produit_historique_y2027_codecip13_idx ON ceps.produit_historique_y2027 USING btree (codecip13);


--
-- TOC entry 5016 (class 1259 OID 16695)
-- Name: tarif_historique_default_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX tarif_historique_default_codecip13_idx ON ceps.tarif_historique_default USING btree (codecip13);


--
-- TOC entry 5010 (class 1259 OID 16693)
-- Name: tarif_historique_y2026_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX tarif_historique_y2026_codecip13_idx ON ceps.tarif_historique_y2026 USING btree (codecip13);


--
-- TOC entry 5013 (class 1259 OID 16694)
-- Name: tarif_historique_y2027_codecip13_idx; Type: INDEX; Schema: ceps; Owner: -
--

CREATE INDEX tarif_historique_y2027_codecip13_idx ON ceps.tarif_historique_y2027 USING btree (codecip13);


--
-- TOC entry 5031 (class 0 OID 0)
-- Name: produit_historique_default_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_produit_hist_cip ATTACH PARTITION ceps.produit_historique_default_codecip13_idx;


--
-- TOC entry 5032 (class 0 OID 0)
-- Name: produit_historique_default_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.produit_historique_pkey ATTACH PARTITION ceps.produit_historique_default_pkey;


--
-- TOC entry 5027 (class 0 OID 0)
-- Name: produit_historique_y2026_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_produit_hist_cip ATTACH PARTITION ceps.produit_historique_y2026_codecip13_idx;


--
-- TOC entry 5028 (class 0 OID 0)
-- Name: produit_historique_y2026_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.produit_historique_pkey ATTACH PARTITION ceps.produit_historique_y2026_pkey;


--
-- TOC entry 5029 (class 0 OID 0)
-- Name: produit_historique_y2027_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_produit_hist_cip ATTACH PARTITION ceps.produit_historique_y2027_codecip13_idx;


--
-- TOC entry 5030 (class 0 OID 0)
-- Name: produit_historique_y2027_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.produit_historique_pkey ATTACH PARTITION ceps.produit_historique_y2027_pkey;


--
-- TOC entry 5037 (class 0 OID 0)
-- Name: tarif_historique_default_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_tarif_hist_cip ATTACH PARTITION ceps.tarif_historique_default_codecip13_idx;


--
-- TOC entry 5038 (class 0 OID 0)
-- Name: tarif_historique_default_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.tarif_historique_pkey ATTACH PARTITION ceps.tarif_historique_default_pkey;


--
-- TOC entry 5033 (class 0 OID 0)
-- Name: tarif_historique_y2026_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_tarif_hist_cip ATTACH PARTITION ceps.tarif_historique_y2026_codecip13_idx;


--
-- TOC entry 5034 (class 0 OID 0)
-- Name: tarif_historique_y2026_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.tarif_historique_pkey ATTACH PARTITION ceps.tarif_historique_y2026_pkey;


--
-- TOC entry 5035 (class 0 OID 0)
-- Name: tarif_historique_y2027_codecip13_idx; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.idx_tarif_hist_cip ATTACH PARTITION ceps.tarif_historique_y2027_codecip13_idx;


--
-- TOC entry 5036 (class 0 OID 0)
-- Name: tarif_historique_y2027_pkey; Type: INDEX ATTACH; Schema: ceps; Owner: -
--

ALTER INDEX ceps.tarif_historique_pkey ATTACH PARTITION ceps.tarif_historique_y2027_pkey;


--
-- TOC entry 5041 (class 2606 OID 16710)
-- Name: rejetintegration rejetintegration_idintegration_fkey; Type: FK CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.rejetintegration
    ADD CONSTRAINT rejetintegration_idintegration_fkey FOREIGN KEY (idintegration) REFERENCES ceps.integrationfichier(idintegration) ON DELETE CASCADE;


--
-- TOC entry 5039 (class 2606 OID 16411)
-- Name: tarif tarif_codecip13_fkey; Type: FK CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif
    ADD CONSTRAINT tarif_codecip13_fkey FOREIGN KEY (codecip13) REFERENCES ceps.produit(codecip13);


--
-- TOC entry 5040 (class 2606 OID 16416)
-- Name: tarif tarif_idintegration_fkey; Type: FK CONSTRAINT; Schema: ceps; Owner: -
--

ALTER TABLE ONLY ceps.tarif
    ADD CONSTRAINT tarif_idintegration_fkey FOREIGN KEY (idintegration) REFERENCES ceps.integrationfichier(idintegration) ON DELETE CASCADE;


-- Completed on 2026-06-19 11:52:08

--
-- PostgreSQL database dump complete
--

\unrestrict 5IqIX3AkTG8SQDeKR3If9hKaY4KVZdtU91wobelrl5c6LZFhczxXI4TghAyOHxo

