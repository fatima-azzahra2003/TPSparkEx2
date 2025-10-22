package org.sid;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.Properties;

public class HopitalSparkApp {

    public static void main(String[] args) {
        // 1. Création de la session Spark
        SparkSession spark = SparkSession.builder()
                .appName("HopitalSparkSQL")
                .master("local[*]") // pour exécution locale
                .getOrCreate();

        // 2. Paramètres de connexion MySQL
        String url = "jdbc:mysql://localhost:3306/DB_HOPITAL";
        Properties properties = new Properties();
        properties.put("user", "root");
        properties.put("password", "");
        properties.put("driver", "com.mysql.cj.jdbc.Driver");

        // 3. Chargement des tables MySQL en DataFrames
        Dataset<Row> patientsDF = spark.read().jdbc(url, "PATIENTS", properties);
        Dataset<Row> medecinsDF = spark.read().jdbc(url, "MEDECINS", properties);
        Dataset<Row> consultationsDF = spark.read().jdbc(url, "CONSULTATIONS", properties);

        // 4. Création de vues temporaires pour utiliser SQL
        patientsDF.createOrReplaceTempView("PATIENTS");
        medecinsDF.createOrReplaceTempView("MEDECINS");
        consultationsDF.createOrReplaceTempView("CONSULTATIONS");

        System.out.println("=== Tables chargées depuis MySQL ===");
        patientsDF.show();
        medecinsDF.show();
        consultationsDF.show();

        // -------------------------------
        // QUESTION 1 : Nombre de consultations par jour
        // -------------------------------
        Dataset<Row> nbConsultParJour = spark.sql("""
            SELECT DATE_CONSULTATION, COUNT(*) AS NOMBRE_CONSULTATIONS
            FROM CONSULTATIONS
            GROUP BY DATE_CONSULTATION
            ORDER BY DATE_CONSULTATION
        """);

        System.out.println("\n=== Nombre de consultations par jour ===");
        nbConsultParJour.show();

        // -------------------------------
        // QUESTION 2 : Nombre de consultations par médecin
        // -------------------------------
        Dataset<Row> nbConsultParMedecin = spark.sql("""
            SELECT M.NOM, M.PRENOM, COUNT(C.ID) AS NOMBRE_CONSULTATIONS
            FROM CONSULTATIONS C
            JOIN MEDECINS M ON C.ID_MEDECIN = M.ID
            GROUP BY M.NOM, M.PRENOM
            ORDER BY NOMBRE_CONSULTATIONS DESC
        """);

        System.out.println("\n=== Nombre de consultations par médecin ===");
        nbConsultParMedecin.show();

        // -------------------------------
        // QUESTION 3 : Nombre de patients différents par médecin
        // -------------------------------
        Dataset<Row> nbPatientsParMedecin = spark.sql("""
            SELECT M.NOM, M.PRENOM, COUNT(DISTINCT C.ID_PATIENT) AS NOMBRE_PATIENTS
            FROM CONSULTATIONS C
            JOIN MEDECINS M ON C.ID_MEDECIN = M.ID
            GROUP BY M.NOM, M.PRENOM
            ORDER BY NOMBRE_PATIENTS DESC
        """);

        System.out.println("\n=== Nombre de patients par médecin ===");
        nbPatientsParMedecin.show();

        // 5. Fermeture de la session Spark
        spark.stop();
    }
}
