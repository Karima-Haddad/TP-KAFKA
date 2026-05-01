package tn.utm.kafka;

/**
 * Main entry point - Orchestrateur du pipeline Kafka
 */
public class App {
    public static void main(String[] args) {
        System.out.println("🎯 Pipeline Kafka - POS Events");
        System.out.println("================================");
        System.out.println("Composants :");
        System.out.println("  1. SimulateurCaisse    - Producteur d'événements POS");
        System.out.println("  2. ChiffreAffairesParVille - Consommateur des ventes");
        System.out.println("\n⚠️  Exécutez chaque composant dans un terminal séparé :");
        System.out.println("  Terminal 1 : java -cp ... tn.utm.kafka.SimulateurCaisse");
        System.out.println("  Terminal 2 : java -cp ... tn.utm.kafka.ChiffreAffairesParVille");
    }
}
