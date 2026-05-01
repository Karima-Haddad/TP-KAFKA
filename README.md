# 📦 Mini-projet Kafka — Pipeline de logs en temps réel

## 🎯 Objectif

Ce projet met en place un pipeline de traitement de logs en temps réel avec Apache Kafka.
Des caisses (POS) envoient des événements (VENTE, RETOUR, OUVERTURE), qui sont ensuite :

* Agrégés pour calculer le chiffre d’affaires par ville
* Analysés pour détecter des anomalies (retours > 200 DT)

---

## 🏗️ Architecture

* **Producers** : `SimulateurCaisse`
* **Topic principal** : `pos-events`
* **Consumers** :

  * `ChiffreAffairesParVille` (groupe `ca-1`)
  * `DetecteurAnomalies` (groupe `alerte-1`)
* **Topic d’alertes** : `alertes-retours`

---

## ⚙️ Prérequis

* Java JDK 17+
* Apache Kafka installé (mode KRaft)
* Maven installé
* OS : Windows / Linux / macOS

---

## 🚀 Étapes de démarrage

### 1. Démarrer Kafka

```bash
kafka-server-start.sh config/kraft/server.properties
```

👉 (Windows : utiliser `.bat`)

---

### 2. Créer les topics

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pos-events --partitions 4 --replication-factor 1

kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alertes-retours --partitions 2 --replication-factor 1
```

---

### 3. Compiler le projet

```bash
mvn clean package
```

---

### 4. Lancer les simulateurs (Producers)

Dans 2 terminaux différents :

```bash
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse"
```

---

### 5. Lancer le consommateur Chiffre d’Affaires

Dans 3 terminaux différents :

```bash
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.ChiffreAffairesParVille"
```

👉 Les instances appartiennent au même groupe `ca-1` → répartition automatique des partitions (rebalance)

---

### 6. Lancer le détecteur d’anomalies

```bash
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.DetecteurAnomalies"
```

---

### 7. Observer les alertes

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic alertes-retours --from-beginning
```

---

## 🔍 Tests réalisés

* ✔ Envoi de messages en continu (simulation de caisses)
* ✔ Calcul du chiffre d’affaires en temps réel
* ✔ Détection des retours supérieurs à 200 DT
* ✔ Test du rebalance avec plusieurs consumers
* ✔ Relecture des messages après arrêt (grâce au commit manuel)

---

## 🧠 Concepts Kafka utilisés

* Topics & Partitions
* Consumer Groups & Rebalance
* Offsets & Commit manuel
* Producteur avec idempotence (`acks=all`)
* Traitement en temps réel

---

## 📌 Remarques

* Le partitionnement est basé sur la **clé = ville**
* Les événements d’une même ville restent ordonnés
* Le projet fonctionne en mono-broker (mode TP)

---

## 👩‍💻 Auteur

Projet réalisé dans le cadre du TP Apache Kafka — Pipeline de logs en temps réel.
