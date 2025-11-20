### Tweetoscope

Un petit projet Java/Maven pour observer des tendances de hashtags Twitter. Il peut lire des tweets depuis plusieurs sources (simulation, fichier enregistré, etc.), extraire les hashtags, compter leurs occurrences et afficher en direct un histogramme des plus populaires.

### Prérequis
- **Java 11** (JDK 11)
- **Maven 3.6+**

### Installation
Depuis la racine du projet :

```bash
mvn clean package
# (optionnel) télécharger les dépendances dans target/dependency
mvn dependency:copy-dependencies -DoutputDirectory=target/dependency
```

### CI/CD & rapport
- Chaque push déclenche la job GitLab CI `build_report` qui compile automatiquement `report.tex` (image Docker `blang/latex:ctanfull`). L’artefact `report.pdf` est disponible dans l’onglet *Jobs* de GitLab pour vérifier la compilation.
- La job `unit_tests` lance `mvn test` avec JUnit 5 pour vérifier le filtre « tweets récents » et les futurs tests Java avant de générer le rapport.
- La job `sonar_analysis` suit le tutoriel Sonar : elle exécute `mvn verify ... sonar` (image `maven:3.9.6-eclipse-temurin-11`) et pousse les métriques vers SonarCloud (`sonar.projectKey=centralesupelec_weetoscope25_group-3_elyazidi_boubee`, organisation `centralesupeleckey`). Pensez à créer le projet SonarCloud à partir du tutoriel et à définir la variable GitLab `SONAR_TOKEN` contenant le jeton généré.
- Après les tests, la job `docker_build_images` (image `docker:24` + service dind, comme dans le tuto CI/CD) construit les 5 Dockerfiles du dossier `docker/docker/` et pousse les images vers le registre GitLab (`registry.gitlab-student.centralesupelec.fr/antoine.boubee/weetoscope25_group-3_elyazidi_boubee/<service>:latest`). Ces images sont ensuite consommées par le `docker-compose` et les manifests Kubernetes.
- Les commits sur `main` lancent en plus la job `pages` : le PDF est publié via GitLab Pages et accessible ici : [rapport construit automatiquement](https://weetoscope25-group-3-elyazidi-boubee-a2c6dd.pages-student.centralesupelec.fr/report.pdf). L’index `public/index.html` fournit également un lien de téléchargement.
- Si la compilation LaTeX échoue, consultez les logs du job `build_report`; il suffit de corriger `report.tex` puis de pousser les modifications pour relancer le pipeline.

### Qualité de code (SonarCloud)
- Analyses exécutées dans la job CI `sonar_analysis` avec `mvn verify sonar` (génère aussi la couverture JaCoCo `target/site/jacoco/jacoco.xml`).
- Configuration Sonar (clés, organisation, URL) : `pom.xml` et `sonar-project.properties` (`centralesupelec_weetoscope25_group-3_elyazidi_boubee`, organisation `centralesupeleckey`).
- Variables CI requises : `SONAR_TOKEN` (jeton SonarCloud). Si vous testez en local sans Maven installé, utilisez directement l’image Docker Maven :
```bash
docker run --rm -v \"$PWD\":/ws -w /ws maven:3.9.6-eclipse-temurin-11 mvn -B verify org.sonarsource.scanner.maven:sonar-maven-plugin:sonar -Dsonar.login=\"<SONAR_TOKEN>\"
```

### Lancer l’application
Classe principale : `tweetoscope.TweetoscopeApp`

Sans config de plugin d’exec dans le `pom.xml`, lancez via la ligne de commande Java :

```bash
java -cp target/classes:target/dependency/* tweetoscope.TweetoscopeApp [options]
```

Exemples rapides :
- Exécution par défaut (source enregistrée + aucun filtre, top 5) :
```bash
java -cp target/classes:target/dependency/* tweetoscope.TweetoscopeApp
```
- Source aléatoire et top 10 :
```bash
java -cp target/classes:target/dependency/* tweetoscope.TweetoscopeApp -s random -n 10
```
- Source enregistrée (par défaut) avec filtre langue anglaise :
```bash
java -cp target/classes:target/dependency/* tweetoscope.TweetoscopeApp -f language
```

### Options de ligne de commande
- `-s, --source` : source des Tweets. Valeurs possibles :
  - `scenario` (scénario simulé)
  - `random` (tweets simulés aléatoires)
  - `recorded` (fichier de tweets enregistrés) — valeur par défaut
  - `filtered` (flux filtré via API Twitter)
  - `sampled` (échantillon 1% via API Twitter)

  Note : Les sources « filtered »/« sampled » dépendent des accès API Twitter, dont les offres gratuites ont changé (obsolètes depuis 2023 pour la lecture). Préférez `recorded`, `random` ou `scenario`.

- `-f, --filtering` : stratégie de filtrage. Valeurs possibles :
  - `none` (aucun filtre) — valeur par défaut
  - `language` (ne garde qu’une langue ; par défaut anglais `en` dans le code)
  - `country` (par pays ; dépend des données de localisation)
  - `accountCreationYear` (année de création du compte)

- `-n, --nbTop` : nombre de hashtags affichés dans le classement (par défaut : 5).

### Configuration par défaut
- Source : `recorded`
- Fichier d’entrée pour `recorded` : `../TestBases/miniTestBase.txt`
- Filtrage : `none`
- Top N : `5`

### Structure du projet
- `src/main/java/tweetoscope/` :
  - `TweetoscopeApp.java` : point d’entrée, parsing des options, assemblage du pipeline
  - `HashtagExtractor.java` : extraction des hashtags
  - `HashtagCounter.java` : comptage/top N
  - `Visualizor.java` : affichage graphique (histogramme)
  - `tweetsFilter/` : filtres (`LangTweetFilter`, `CountryCodeTweetFilter`, etc.)
- `tweetsProducer/` : sources de tweets (mock aléatoire, enregistré, scénario, API)

### Architecture et exécution distribuée
- Services conteneurisés (répertoires `docker/docker/<service>`) :
  - `tweets-producer` publie les tweets dans `tweets.raw` ;
  - `filter-service` applique les filtres et alimente `tweets.filtered` ;
  - `hashtag-extractor` extrait chaque hashtag vers `hashtags.extracted` ;
  - `topk-counter` agrège les hashtags et publie le Top-K dans `hashtags.topk` ;
  - `visualizer` consomme le Top-K et affiche un histogramme.
- Topics Kafka (clé \& partitions) : `tweets.raw` (6, `tweetId`), `tweets.filtered` (6, `tweetId`), `hashtags.extracted` (12, `hashtag`), `hashtags.topk` (3, `windowId`).
- Exécution locale : après avoir construit les images (ou en tirant celles du registre), lancez `docker compose up` pour démarrer Kafka + les cinq services (cf. `docker-compose.yml`).
- Les images CI sont poussées sous `registry.gitlab-student.centralesupelec.fr/antoine.boubee/weetoscope25_group-3_elyazidi_boubee/<service>:latest` ; sinon, construisez-les en local avec `docker build -f docker/docker/<service>/Dockerfile .`.

### Démonstration (tâche 17)
- Vidéo de démonstration (CI/CD + tolérance aux pannes) : https://centralesupelec-my.sharepoint.com/:v:/g/personal/nabil_elyazidi_student-cs_fr/IQBBfiNie2ZiSaqSbCPNrOyvARSNMEh0p_Ge_DE4VJvyiAM?e=aVaADU
- Contenu : push d’une modification et observation du pipeline (tests, Sonar, build d’images), puis arrêt contrôlé d’un service pour montrer le comportement dégradé (ex. accumulation Kafka) et la reprise.
- La vidéo n’est pas stockée sur GitLab ; hébergée ailleurs (Filesender, etc.) et référencée ici et dans le rapport.

### Remarques
- Pour utiliser les sources en ligne (`filtered`/`sampled`), vous devez disposer d’un accès API Twitter compatible et configurer les clés (non fourni ici). Ces modes sont susceptibles de ne plus fonctionner avec les offres gratuites actuelles.
- Si vous préférez lancer via Maven Exec Plugin, vous pouvez ajouter une configuration `exec-maven-plugin` et utiliser :
```bash
mvn -q compile exec:java -Dexec.mainClass=tweetoscope.TweetoscopeApp -Dexec.args="[options]"
```

### Licence
Code sous **LGPL-3.0** (voir en-têtes des fichiers source).

