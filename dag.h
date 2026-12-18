#ifndef DAG_H
#define DAG_H

#include <stdbool.h>
#include <pthread.h>

typedef struct {
    int id;
    char* cmd;
    int* parents;
    int parents_count;
    int* children;
    int children_count;

    int barrier_idx; // Индекс барьера в массиве barriers (-1, если барьера нет)

    // Поля для валидации
    int state;
    bool visited;

    // Поля для динамического запуска
    int deps_left;
    bool started;
    pid_t pid; // PID активного дочернего процесса
} JobNode;

typedef struct {
    char* name;
    int* job_indices;
    int count;
    pthread_barrier_t bar;
} BarrierGroup;

typedef struct {
    JobNode* nodes;
    int nodes_count;
    BarrierGroup* barriers;
    int barriers_count;
} DagContext;

// Функции парсера (parser.c)
DagContext* load_dag_from_json(const char* filename);
void free_dag(DagContext* ctx);

// Функции проверки и запуска (engine.c)
bool validate_dag(DagContext* ctx);
bool execute_dag(DagContext* ctx, int max_parallel);

#endif