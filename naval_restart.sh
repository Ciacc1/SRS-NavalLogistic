#!/bin/bash
 
NAMESPACE="kafka-infra"
# Usa un nome specifico per il pod del broker
BROKER_POD="marco-cluster-broker-controller-0"
 
echo "--- INIZIO RESET TOPIC RIGIDO ---"
 
# 1. Spegniamo i simulatori
echo "1. Spegnimento simulatori (scale down)..."
kubectl scale deployment marco-safety-observer --replicas=0 -n $NAMESPACE
kubectl scale deployment marco-vrp-engine --replicas=0 -n $NAMESPACE
kubectl scale deployment naval-dashboard --replicas=0 -n $NAMESPACE
kubectl scale deployment simulator-cargo --replicas=0 -n $NAMESPACE
kubectl scale deployment simulator-disaster --replicas=0 -n $NAMESPACE
kubectl scale deployment simulator-fleet --replicas=0 -n $NAMESPACE
 
echo "⏳ Attesa spegnimento completo dei pod..."
sleep 10
 
# 2. Cancellazione a livello Kubernetes
echo "2. Cancellazione logica delle risorse KafkaTopic su Kubernetes..."
kubectl delete kafkatopic --all -n $NAMESPACE
 
echo "⏳ Pausa per permettere all'Operatore K8s di applicare le modifiche..."
sleep 10
 
# 3. Pulizia profonda (Tutti i topic del dominio MARCO)
echo "3. Cancellazione fisica dei topic dal broker..."
# Abbiamo inserito tutti i topic trascritti, escludendo rigorosamente __consumer_offsets
TOPICS_TO_DELETE="agent.disaster.triggers agent.fleet.triggers cargo.orders delivery.completed disaster.events fleet.assignment.ack fleet.assignments fleet.positions fleet.spawn_proposals fleet.state.partials marco.agent.activity system_commands"
 
for TOPIC in $TOPICS_TO_DELETE; do
    echo "Eliminazione forzata del topic: $TOPIC"
    kubectl exec -it $BROKER_POD -n $NAMESPACE -- bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$TOPIC" --if-exists
done
 
# 4. PAUSA DI SICUREZZA (Ritardo dischi)
echo "⏳ Pausa tecnica di 15 secondi per permettere a Kafka di rimuovere i file dai dischi (Log Segments)..."
sleep 15
 
# 5. Ricreazione pulita
echo "4. Ricreazione dei topic da zero (Applicazione manifest)..."
kubectl apply -f k8s/kafka-topics.yaml -n $NAMESPACE
 
echo "⏳ Attesa per permettere la propagazione dei metadata tra i broker..."
sleep 10
 
# 6. Riaccendiamo il mondo
echo "5. Riaccensione simulatori (scale up)..."
kubectl scale deployment marco-safety-observer --replicas=1 -n $NAMESPACE
kubectl scale deployment marco-vrp-engine --replicas=1 -n $NAMESPACE
kubectl scale deployment naval-dashboard --replicas=1 -n $NAMESPACE
kubectl scale deployment simulator-cargo --replicas=1 -n $NAMESPACE
kubectl scale deployment simulator-disaster --replicas=1 -n $NAMESPACE
kubectl scale deployment simulator-fleet --replicas=1 -n $NAMESPACE
 
echo "✅ --- RESET COMPLETATO CON SUCCESSO! ---"