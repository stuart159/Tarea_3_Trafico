import time
import json
import random
from kafka import KafkaProducer
from datetime import datetime

# Lista de unidades funcionales reales de Colombia
UNIDADES_FUNCIONALES = [
    "Bogotá - Villavicencio",
    "Bogotá - Girardot",
    "Medellín - Bogotá",
    "Cali - Popayán",
    "Barranquilla - Cartagena",
    "Bucaramanga - Barrancabermeja",
    "Pereira - Manizales",
    "Neiva - Pitalito",
    "Armenia - Pereira",
    "Tunja - Sogamoso"
]

TIPOS_VEHICULO = [
    "Automóvil",
    "Bus",
    "Camión",
    "Motocicleta",
    "Camioneta"
]

def generate_traffic_data():
    """Genera datos simulados de tráfico vehicular"""
    return {
        "unidad_funcional": random.choice(UNIDADES_FUNCIONALES),
        "tipo_vehiculo": random.choice(TIPOS_VEHICULO),
        "cantidad": random.randint(1, 50),
        "velocidad_promedio": round(random.uniform(40, 120), 2),
        "fecha": datetime.now().strftime("%Y-%m-%d"),
        "hora": datetime.now().strftime("%H:%M:%S"),
        "timestamp": int(time.time())
    }

print("=" * 80)
print(" PRODUCTOR DE KAFKA - TRÁFICO VEHICULAR ANI")
print("=" * 80)

# Configurar productor de Kafka
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8'),
    acks='all',
    retries=3
)

print("\n Productor iniciado exitosamente")
print(f" Topic: trafico_vehicular")
print(f" Bootstrap server: localhost:9092")
print(f"⏱  Intervalo de envío: 2 segundos")
print("\n" + "=" * 80)
print(" ENVIANDO DATOS DE TRÁFICO...")
print("=" * 80 + "\n")

mensaje_count = 0

try:
    while True:
        # Generar datos de tráfico
        traffic_data = generate_traffic_data()
        
        # Enviar a Kafka
        future = producer.send('trafico_vehicular', value=traffic_data)
        
        # Confirmar envío
        record_metadata = future.get(timeout=10)
        mensaje_count += 1
        
        # Mostrar información del mensaje enviado
        print(f" Mensaje #{mensaje_count}")
        print(f"  Vehículo: {traffic_data['tipo_vehiculo']}")
        print(f"  Unidad: {traffic_data['unidad_funcional']}")
        print(f"   Cantidad: {traffic_data['cantidad']}")
        print(f"   Velocidad: {traffic_data['velocidad_promedio']} km/h")
        print(f"   Hora: {traffic_data['hora']}")
        print(f"    Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")
        print("-" * 80)
        
        # Esperar antes del siguiente envío
        time.sleep(2)
        
except KeyboardInterrupt:
    print("\n" + "=" * 80)
    print(" PRODUCTOR DETENIDO POR USUARIO")
    print("=" * 80)
    print(f"\n ESTADÍSTICAS:")
    print(f"   • Total de mensajes enviados: {mensaje_count}")
    print(f"   • Topic: trafico_vehicular")
    print("\n Productor cerrado correctamente\n")
    producer.close()
    
except Exception as e:
    print(f"\n ERROR: {str(e)}")
    producer.close()
