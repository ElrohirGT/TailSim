#include <math.h>
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

const int MAX_ATRACTIONS = 5;
const int MAX_QUERIES = 20;
const int MAX_QUEUE_SPOT = 125;

const int TAG_QUERY = 1;
const int TAG_ANSWER = 2;
const int TAG_DONE = 3;

typedef struct {
  int capacity;
  double round_minutes;
} AtractionInfo;

typedef struct {
  int position;
  double wait_time;
  int round;
} QueryAnswer;

typedef struct {
  int position;
  int atraction_idx;
} Query;

double compute_waiting_time(int position, AtractionInfo *atraction) {
  int round = (int)ceil((double)position / atraction->capacity);
  double time_waiting = (round - 1) * atraction->round_minutes;

  if (time_waiting < 0) {
    time_waiting = 0;
  }

  return time_waiting;
}

void proceso_master(AtractionInfo *atractions, int num_workers) {
  printf("=== Sistema de Consultas de Cola - Parque Temático ===\n\n");
  for (int i = 0; i < MAX_ATRACTIONS; i++) {
    AtractionInfo item = atractions[i];
    printf("Configuración (%d):\n", i + 1);
    printf("  - Capacidad: %d personas/ronda\n", item.capacity);
    printf("  - Duración: %.1f minutos/ronda\n", item.round_minutes);
  }
  printf("\n");

  int query_count = 0;

  // Simular consultas de diferentes personas
  printf("Procesando consultas...\n\n");

  Query queries[MAX_QUERIES] = {};

  for (int i = 0; i < MAX_QUERIES; i++) {
    int position = (rand() % MAX_QUEUE_SPOT) + 1;
    int atraction = (rand() % MAX_ATRACTIONS);
    int worker_id = (i % num_workers) + 1;

    queries[i].position = position;
    queries[i].atraction_idx = atraction;

    // Enviar consulta
    MPI_Send(queries + i, sizeof(Query), MPI_BYTE, worker_id, TAG_QUERY,
             MPI_COMM_WORLD);
  }

  for (int i = 0; i < MAX_QUERIES; i++) {
    int worker_id = (i % num_workers) + 1;

    QueryAnswer answer;
    MPI_Status status;
    MPI_Recv(&answer, sizeof(QueryAnswer), MPI_BYTE, worker_id, TAG_ANSWER,
             MPI_COMM_WORLD, &status);

    printf("Consulta %2d | Posición: %4d | Ronda: %3d | Espera: %6.1f min | "
           "Atraction Idx: %2d | "
           "Worker: %2d\n",
           i + 1, answer.position, answer.round, answer.wait_time,
           queries[i].atraction_idx, worker_id);

    query_count++;
  }

  // Terminar workers
  printf("\nFinalizando workers...\n");
  for (int i = 1; i <= num_workers; i++) {
    int done = -1;
    MPI_Send(&done, 1, MPI_INT, i, TAG_DONE, MPI_COMM_WORLD);
  }

  printf("\nTotal de consultas procesadas: %d\n", query_count);
}

void proceso_worker(int rank, AtractionInfo *atractions) {
  int query_count = 0;

  while (1) {
    MPI_Status status;

    // Recibir consulta o señal de terminar
    MPI_Probe(0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
    // MPI_Recv(&position, 1, MPI_INT, 0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

    if (status.MPI_TAG == TAG_DONE) {
      printf("Worker %d: Finalizando. Consultas atendidas: %d\n", rank,
             query_count);
      break;
    }

    Query query;
    MPI_Recv(&query, sizeof(Query), MPI_BYTE, 0, TAG_QUERY, MPI_COMM_WORLD,
             &status);

    // printf("Received query: - Position: %d - Atraction: %d\n",
    // query.position,
    //        query.atraction_idx);

    // Procesar consulta
    QueryAnswer answer;
    AtractionInfo atraction = atractions[query.atraction_idx];
    // printf("Equivalent atraction (%d): { Capacity: %d, Minutes: %.2f, People:
    // "
    //        "%d }\n",
    //        query.atraction_idx, atraction.capacity, atraction.round_minutes,
    //        atraction.people_in_queue);
    answer.position = query.position;
    answer.wait_time = compute_waiting_time(query.position - 1, &atraction);
    answer.round = (int)ceil((double)query.position / atraction.capacity);

    // Enviar respuesta
    MPI_Send(&answer, sizeof(QueryAnswer), MPI_BYTE, 0, TAG_ANSWER,
             MPI_COMM_WORLD);

    query_count++;
  }
}

int main(int argc, char **argv) {
  int rank, size;

  MPI_Init(&argc, &argv);
  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &size);

  if (size < 2) {
    if (rank == 0) {
      printf("Error: Se necesitan al menos 2 procesos (1 master + 1 worker)\n");
      printf("Ejecuta con: mpirun -np N ./programa (donde N >= 2)\n");
    }
    MPI_Finalize();
    return 1;
  }

  // Inicializar datos
  AtractionInfo atractions[MAX_ATRACTIONS] = {};
  for (int i = 0; i < MAX_ATRACTIONS; i++) {
    atractions[i].capacity = rand() % 25;
    atractions[i].round_minutes = 1.0 * (rand() % 10);
  }

  // MPI_Bcast(&atractions, sizeof(AtractionInfo), MPI_BYTE, 0, MPI_COMM_WORLD);

  if (rank == 0) {
    proceso_master(atractions, size - 1);
  } else {
    proceso_worker(rank, atractions);
  }

  MPI_Finalize();
  return 0;
}
