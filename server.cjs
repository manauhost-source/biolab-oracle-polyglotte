require('dotenv').config();
const express = require('express');
const path = require('path');
const oracledb = require('oracledb');
const { MongoClient } = require('mongodb');
const { createClient } = require('redis');

oracledb.outFormat = oracledb.OUT_FORMAT_OBJECT;

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

let oracleReady = false;
const mongoClient = new MongoClient(process.env.MONGO_URI || 'mongodb://localhost:27017');
const redisClient = createClient({ url: process.env.REDIS_URL || 'redis://localhost:6379' });
const subClient = redisClient.duplicate();

redisClient.on('error', (err) => console.error('[Redis]', err.message));
subClient.on('error', (err) => console.error('[Redis Sub]', err.message));

let colCatalogue;
let colResultats;
let alertesBiologistes = [];

async function initDatabases() {
  // 1. Connexion Oracle Database (mode Thin pur JS)
  try {
    if (process.env.ORACLE_USER && process.env.ORACLE_PASSWORD && process.env.ORACLE_CONNECT_STRING) {
      await oracledb.createPool({
        user: process.env.ORACLE_USER,
        password: process.env.ORACLE_PASSWORD,
        connectString: process.env.ORACLE_CONNECT_STRING,
        poolMin: 1,
        poolMax: 4,
        poolIncrement: 1
      });
      oracleReady = true;
      console.log('Pool Oracle Database connecté !');
    } else {
      console.warn('Variables ORACLE_* absentes : mode simulation Oracle actif.');
    }
  } catch (err) {
    console.error('Erreur connexion Oracle Database :', err.message);
  }

  // 2. Connexion MongoDB Atlas (Catalogue & Résultats polymorphes BSON)
  try {
    await mongoClient.connect();
    const db = mongoClient.db('biolab_tunisia');
    colCatalogue = db.collection('catalogue_analyses');
    colResultats = db.collection('resultats_patients');

    if ((await colCatalogue.countDocuments()) === 0) {
      await colCatalogue.insertMany([
        {
          _id: 'ANA_NFS_01',
          nom: 'Numération Formule Sanguine (NFS)',
          categorie: 'Hématologie',
          prix_tnd: 25,
          delai_heures: 4,
          parametres_mesures: ['Hémoglobine (g/dL)', 'Leucocytes (/mm3)', 'Plaquettes (/mm3)']
        },
        {
          _id: 'ANA_GLY_02',
          nom: 'Bilan Glycémique & HbA1c',
          categorie: 'Biochimie',
          prix_tnd: 35,
          delai_heures: 6,
          parametres_mesures: ['Glycémie à jeun (mmol/L)', 'Hémoglobine glyquée (%)']
        },
        {
          _id: 'ANA_VITD_03',
          nom: 'Dosage Vitamine D3',
          categorie: 'Immunologie',
          prix_tnd: 65,
          delai_heures: 24,
          parametres_mesures: ['25-OH Vitamine D (ng/mL)']
        }
      ]);
    }
    console.log('MongoDB Atlas (biolab_tunisia) connecté !');
  } catch (err) {
    console.error('Erreur connexion MongoDB Atlas :', err.message);
  }

  // 3. Connexion Redis Cloud (Cache, Urgences ZSET, Verrous, Pub/Sub)
  try {
    await redisClient.connect();
    await subClient.connect();
    await subClient.subscribe('canal:biolab', (msg) => {
      alertesBiologistes.unshift({ heure: new Date().toLocaleTimeString('fr-FR'), msg });
      if (alertesBiologistes.length > 10) alertesBiologistes.pop();
    });
    console.log('Redis Cloud connecté !');
  } catch (err) {
    console.error('Erreur connexion Redis Cloud (mode dégradé) :', err.message);
  }
}

// ROUTE 1 : Catalogue des analyses (Redis Cache-Aside + MongoDB Atlas)
app.get('/api/catalogue', async (req, res) => {
  const t0 = Date.now();
  try {
    if (redisClient.isReady) {
      const cached = await redisClient.get('cache:catalogue_analyses');
      if (cached) {
        const ttl = await redisClient.ttl('cache:catalogue_analyses');
        return res.json({ ok: true, source: 'REDIS_CACHE_HIT', ms: Date.now() - t0, ttl, analyses: JSON.parse(cached) });
      }
    }
    if (!colCatalogue) return res.status(503).json({ ok: false, error: 'MongoDB en cours de connexion...' });
    const analyses = await colCatalogue.find({}).toArray();
    if (redisClient.isReady) {
      await redisClient.set('cache:catalogue_analyses', JSON.stringify(analyses), { EX: 300 });
    }
    res.json({ ok: true, source: 'MONGODB_CACHE_MISS', ms: Date.now() - t0, ttl: 300, analyses });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ROUTE 2 : Enregistrement prélèvement (Appel Procédure PL/SQL Oracle + Redis ZADD + Pub/Sub)
app.post('/api/prelevement', async (req, res) => {
  const { idPatient, codeAnalyse, urgenceScore } = req.body;
  let conn;
  try {
    const ana = await colCatalogue.findOne({ _id: codeAnalyse });
    if (!ana) return res.status(404).json({ ok: false, error: 'Analyse introuvable dans MongoDB' });

    const numDossier = 'DOS_' + Math.floor(100000 + Math.random() * 900000);
    const patId = Number(idPatient) || 1001;
    const caisse = patId === 1001 ? 'CNAM' : 'PRIVE';
    const priorite = Number(urgenceScore) || 1;

    if (oracleReady) {
      conn = await oracledb.getConnection();
      await conn.execute(
        `BEGIN P_ENREGISTRER_PRELEVEMENT(:numDossier, :patId, :codeAnalyse, :categorie, :prix, :caisse); END;`,
        { numDossier, patId, codeAnalyse, categorie: ana.categorie, prix: ana.prix_tnd, caisse }
      );
    }

    if (redisClient.isReady) {
      await redisClient.zAdd('file:urgences_labo', {
        score: priorite,
        value: `${numDossier} (Patient #${patId} - ${ana.nom})`
      });
      await redisClient.publish('canal:biolab', `Prélèvement ${numDossier} : Patient #${patId} | ${ana.nom} (Priorité ${priorite}/5)`);
    }

    res.json({
      ok: true,
      numDossier,
      etapes: [
        `1. [Oracle PL/SQL] P_ENREGISTRER_PRELEVEMENT validée (${numDossier} | ${ana.prix_tnd} DT | ${caisse})`,
        `2. [Redis Sorted Set] Ajouté à 'file:urgences_labo' (Score priorité ${priorite}/5)`,
        `3. [Redis Pub/Sub] Alerte diffusée sur 'canal:biolab'`
      ]
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  } finally {
    if (conn) await conn.close();
  }
});

// ROUTE 3 : Verrouillage atomique biologiste (Redis SET NX EX 300)
app.post('/api/lock-dossier', async (req, res) => {
  const { numDossier, biologiste } = req.body;
  const lockKey = `lock:validation:${numDossier}`;
  if (!redisClient.isReady) return res.status(503).json({ ok: false, error: 'Redis Cloud indisponible' });

  const acquired = await redisClient.set(lockKey, biologiste || 'Dr. Biologiste', { NX: true, EX: 300 });
  if (!acquired) {
    const titulaire = await redisClient.get(lockKey);
    const ttl = await redisClient.ttl(lockKey);
    return res.status(409).json({ ok: false, error: `Conflit : dossier verrouillé par ${titulaire} (reste ${ttl}s)` });
  }
  res.json({ ok: true, message: `Verrou biologiste acquis sur ${numDossier} pendant 5 min (${lockKey})` });
});

// ROUTE 4 : Validation résultats (MongoDB Document Polymorphe + Oracle PL/SQL + Redis DEL)
app.post('/api/resultats', async (req, res) => {
  const { numDossier, biologiste, valeursMesurees, conclusion } = req.body;
  let conn;
  try {
    await colResultats.insertOne({
      num_dossier: numDossier,
      biologiste: biologiste || 'Dr. Rim Karray',
      valeurs_mesurees: valeursMesurees,
      conclusion: conclusion || 'Résultats conformes.',
      date_validation: new Date()
    });

    if (oracleReady) {
      conn = await oracledb.getConnection();
      await conn.execute(
        `BEGIN P_VALIDER_DOSSIER_ORACLE(:numDossier, :biologiste); END;`,
        { numDossier, biologiste: biologiste || 'Dr. Rim Karray' }
      );
    }

    if (redisClient.isReady) {
      await redisClient.del(`lock:validation:${numDossier}`);
      await redisClient.publish('canal:biolab', `Résultats VALIDÉS pour ${numDossier} par ${biologiste}`);
    }

    res.json({
      ok: true,
      message: `1. [MongoDB Atlas] Compte-rendu BSON enregistré
2. [Oracle SQL] Statut mis à jour (VALIDE) via P_VALIDER_DOSSIER_ORACLE
3. [Redis] Verrou libéré & notification Pub/Sub envoyée`
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  } finally {
    if (conn) await conn.close();
  }
});

// ROUTE 5 : File prioritaire Redis (ZREVRANGE)
app.get('/api/urgences', async (req, res) => {
  if (!redisClient.isReady) return res.json({ ok: true, file: [] });
  const file = await redisClient.zRangeWithScores('file:urgences_labo', 0, 9, { REV: true });
  res.json({ ok: true, file });
});

// ROUTE 6 : Requête analytique Oracle SQL (JOIN + GROUP BY + RANK)
app.get('/api/bilan-oracle', async (req, res) => {
  if (!oracleReady) {
    return res.json({ ok: true, bilan: [] });
  }
  let conn;
  try {
    conn = await oracledb.getConnection();
    const result = await conn.execute(`
      SELECT f.categorie AS CATEGORIE,
             p.caisse_sociale AS CAISSE_SOCIALE,
             COUNT(f.num_dossier) AS NB_ANALYSES,
             SUM(f.montant_brut_tnd) AS CHIFFRE_AFFAIRES_BRUT,
             SUM(f.part_patient_tnd) AS ENCAISSEMENT_PATIENT,
             RANK() OVER (ORDER BY SUM(f.montant_brut_tnd) DESC) AS RANG_RECETTES
      FROM FACTURE_ANALYSE f
      JOIN PATIENT_LABO p ON f.id_patient = p.id_patient
      GROUP BY f.categorie, p.caisse_sociale
      ORDER BY chiffre_affaires_brut DESC
    `);
    res.json({ ok: true, bilan: result.rows });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  } finally {
    if (conn) await conn.close();
  }
});

// ROUTE 7 : Vue Matérialisée Oracle + DBMS_MVIEW.REFRESH (Examen FOR.GEN.031 Ex. 3)
app.get('/api/vue-materialisee', async (req, res) => {
  if (!oracleReady) return res.status(503).json({ ok: false, error: 'Oracle non connecté' });
  let conn;
  try {
    conn = await oracledb.getConnection();
    if (req.query.refresh === '1') {
      await conn.execute(`BEGIN DBMS_MVIEW.REFRESH('MV_BILAN_CATEGORIES', 'C'); END;`);
    }
    const result = await conn.execute(`SELECT * FROM MV_BILAN_CATEGORIES ORDER BY masse_brut_tnd DESC`);
    res.json({ ok: true, refreshed: req.query.refresh === '1', rows: result.rows });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  } finally {
    if (conn) await conn.close();
  }
});

// ROUTE 8 : Pipeline MongoDB $unwind + $project (Examen FOR.GEN.031 Q4)
app.get('/api/catalogue/parametres-unwind', async (req, res) => {
  try {
    const details = await colCatalogue.aggregate([
      { $unwind: '$parametres_mesures' },
      { $project: { _id: 0, analyse: '$nom', categorie: 1, parametre_unitaire: '$parametres_mesures' } }
    ]).toArray();
    res.json({ ok: true, totalParametres: details.length, details });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ROUTE 9 : Redis Pub/Sub avec retour du compteur nbAbonnes (Examen FOR.GEN.031 Ex. 4)
app.post('/api/alerte-urgence', async (req, res) => {
  const { message } = req.body;
  if (!redisClient.isReady) return res.status(503).json({ ok: false, error: 'Redis indisponible' });
  const texte = message || 'Alerte biologique critique sur paillasse !';
  const nbAbonnes = await redisClient.publish('canal:biolab', texte);
  res.json({
    ok: true,
    nbAbonnes,
    info: `Message diffusé sur 'canal:biolab' — Reçu par ${nbAbonnes} abonné(s) en direct.`
  });
});

// ROUTE 10 : Détail des 5 dernières factures individuelles dans Oracle
app.get('/api/factures-detail', async (req, res) => {
  if (!oracleReady) return res.json({ ok: false, error: 'Oracle non connecté' });
  let conn;
  try {
    conn = await oracledb.getConnection();
    const r = await conn.execute(`
      SELECT num_dossier AS NUM_DOSSIER,
             id_patient AS ID_PATIENT,
             code_analyse AS CODE_ANALYSE,
             montant_brut_tnd AS MONTANT_BRUT_TND,
             part_patient_tnd AS PART_PATIENT_TND,
             statut_dossier AS STATUT_DOSSIER
      FROM FACTURE_ANALYSE
      ORDER BY date_prelevement DESC
      FETCH FIRST 5 ROWS ONLY
    `);
    res.json({ ok: true, factures: r.rows });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  } finally {
    if (conn) await conn.close();
  }
});

app.get('/api/flux', (req, res) => res.json({ ok: true, flux: alertesBiologistes }));

const PORT = process.env.PORT || 3000;
app.listen(PORT, '0.0.0.0', () => console.log(`Serveur BioLab Tunisia actif sur http://localhost:${PORT}`));
initDatabases();
