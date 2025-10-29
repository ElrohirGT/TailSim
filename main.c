#include <math.h>
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

const int MAX_QUERIES = 500 * 500;

const int TAG_QUERY = 1;
const int TAG_ANSWER = 2;
const int TAG_DONE = 3;

typedef struct {
  int capacity;
  double round_minutes;
  int people_in_queue;
} AtractionInfo;

typedef struct {
  int position;
  double wait_time;
  int round;
} QueryAnswer;

double calcular_tiempo_espera(int posicion, AtractionInfo *atraccion) {
  int ronda = (int)ceil((double)(posicion + 1) / atraccion->capacity);
  return (ronda - 1) * atraccion->round_minutes;
}

void proceso_master(AtractionInfo *atraction, int num_workers) {
  printf("=== Sistema de Consultas de Cola - Parque Temático ===\n\n");
  printf("Configuración:\n");
  printf("  - Capacidad: %d personas/ronda\n", atraction->capacity);
  printf("  - Duración: %.1f minutos/ronda\n", atraction->round_minutes);
  printf("  - Personas en cola: %d\n\n", atraction->people_in_queue);

  int query_count = 0;

  // Simular consultas de diferentes personas
  printf("Procesando consultas...\n\n");

  for (int i = 0; i < MAX_QUERIES; i++) {
    int position = (rand() % atraction->people_in_queue) + 1;
    int worker_id = (i % num_workers) + 1;

    // Enviar consulta
    MPI_Send(&position, 1, MPI_INT, worker_id, TAG_QUERY, MPI_COMM_WORLD);
  }

  for (int i = 0; i < MAX_QUERIES; i++) {
    int worker_id = (i % num_workers) + 1;

    QueryAnswer answer;
    MPI_Status status;
    MPI_Recv(&answer, sizeof(QueryAnswer), MPI_BYTE, worker_id, TAG_ANSWER,
             MPI_COMM_WORLD, &status);

    printf("Consulta %2d | Posición: %3d | Ronda: %2d | Espera: %.1f min | "
           "Worker: %d\n",
           i + 1, answer.position, answer.round, answer.wait_time, worker_id);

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

void proceso_worker(int rank, AtractionInfo *atraction) {
  int query_count = 0;

  while (1) {
    int position;
    MPI_Status status;

    // Recibir consulta o señal de terminar
    MPI_Recv(&position, 1, MPI_INT, 0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

    if (status.MPI_TAG == TAG_DONE) {
      printf("Worker %d: Finalizando. Consultas atendidas: %d\n", rank,
             query_count);
      break;
    }

    // Procesar consulta
    QueryAnswer answer;
    answer.position = position;
    answer.wait_time = calcular_tiempo_espera(position - 1, atraction);
    answer.round = (int)ceil((double)position / atraction->capacity);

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

  AtractionInfo atraction;

  // Inicializar datos
  if (rank == 0) {
    srand(6969);
    atraction.capacity = 5;
    atraction.round_minutes = 2.0;
    atraction.people_in_queue = 15;
  }

  MPI_Bcast(&atraction, sizeof(AtractionInfo), MPI_BYTE, 0, MPI_COMM_WORLD);

  if (rank == 0) {
    proceso_master(&atraction, size - 1);
  } else {
    proceso_worker(rank, &atraction);
  }

  MPI_Finalize();
  return 0;
}
