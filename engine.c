#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include "dag.h"
#include <unistd.h>
#include <sys/wait.h>
#include <signal.h>

// Блок валидации
static bool has_cycle(JobNode* nodes, int idx) {
    nodes[idx].state = 1;
    for (int i = 0; i < nodes[idx].parents_count; i++) {
        int p = nodes[idx].parents[i];
        if (nodes[p].state == 1) return true;
        if (nodes[p].state == 0 && has_cycle(nodes, p)) return true;
    }
    nodes[idx].state = 2;
    return false;
}

static void dfs_undirected(DagContext* ctx, int idx) {
    JobNode* nodes = ctx->nodes;
    nodes[idx].visited = true;

    for (int i = 0; i < nodes[idx].parents_count; i++) {
        int p = nodes[idx].parents[i];
        if (!nodes[p].visited) dfs_undirected(ctx, p);
    }
    for (int i = 0; i < nodes[idx].children_count; i++) {
        int c = nodes[idx].children[i];
        if (!nodes[c].visited) dfs_undirected(ctx, c);
    }
    if (nodes[idx].barrier_idx >= 0) {
        BarrierGroup* bg = &ctx->barriers[nodes[idx].barrier_idx];
        for (int i = 0; i < bg->count; i++) {
            int peer = bg->job_indices[i];
            if (!nodes[peer].visited) dfs_undirected(ctx, peer);
        }
    }
}

static int run_command(JobNode* job, pthread_mutex_t* lock) {
    pid_t pid = fork();
    
    if (pid < 0) {
        perror("[Error] fork failed");
        return -1;
    }
    
    if (pid == 0) {
        // Выделяем дочерний процесс в отдельную группу, чтобы kill(-pid, ...) убил всё
        setpgid(0, 0);
        execl("/bin/sh", "sh", "-c", job->cmd, (char*)NULL);
        perror("[Error] execl failed");
        _exit(127);
    }
    
    // Сохраняем PID активного процесса под мьютексом
    pthread_mutex_lock(lock);
    job->pid = pid;
    pthread_mutex_unlock(lock);

    int status = 0;
    waitpid(pid, &status, 0);

    // Процесс завершился — обнуляем PID
    pthread_mutex_lock(lock);
    job->pid = 0;
    pthread_mutex_unlock(lock);
    
    if (WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    return -1;
}



// Проверка достижимости узла target из узла curr
static bool is_reachable(JobNode* nodes, int curr, int target) {
    if (curr == target) return true;
    for (int i = 0; i < nodes[curr].children_count; i++) {
        if (is_reachable(nodes, nodes[curr].children[i], target)) return true;
    }
    return false;
}

bool validate_dag(DagContext* ctx) {
    JobNode* nodes = ctx->nodes;
    int count = ctx->nodes_count;

    int starts = 0, ends = 0;
    for (int i = 0; i < count; i++) {
        if (nodes[i].parents_count == 0) starts++;
        if (nodes[i].children_count == 0) ends++;
    }
    if (starts == 0 || ends == 0) {
        printf("[Validator] Ошибка: нет старта (%d) или конца (%d)\n", starts, ends);
        return false;
    }
    for (int i = 0; i < count; i++) {
        if (nodes[i].state == 0 && has_cycle(nodes, i)) {
            printf("[Validator] Ошибка: обнаружен цикл!\n");
            return false;
        }
    }
    dfs_undirected(ctx, 0);
    for (int i = 0; i < count; i++) {
        if (!nodes[i].visited) {
            printf("[Validator] Ошибка: узел id=%d оторван от остального графа\n", nodes[i].id);
            return false;
        }
    }

    // Проверка на deadlock внутри одного барьера
    for (int b = 0; b < ctx->barriers_count; b++) {
        BarrierGroup* bg = &ctx->barriers[b];
        for (int i = 0; i < bg->count; i++) {
            for (int j = 0; j < bg->count; j++) {
                if (i != j && is_reachable(nodes, bg->job_indices[i], bg->job_indices[j])) {
                    printf("[Validator] Ошибка: джобы id=%d и id=%d зависят друг от друга и стоят на одном барьере '%s' (deadlock)!\n",
                           nodes[bg->job_indices[i]].id, nodes[bg->job_indices[j]].id, bg->name);
                    return false;
                }
            }
        }
    }
    return true;
}

// Блок выполнения
typedef struct {
    DagContext* ctx;
    int* active_threads;
    sem_t* limit_sem;
    pthread_mutex_t* lock;
    pthread_cond_t* state_changed;
    int* completed_count;
    bool* has_error;
} RuntimeState;

typedef struct {
    RuntimeState* rt;
    int job_idx;
} ThreadArg;

// Разблокировка всех детей одного джоба (вызывается под мьютексом)
static void unlock_children(RuntimeState* rt, int job_idx) {
    JobNode* job = &rt->ctx->nodes[job_idx];
    for (int c = 0; c < job->children_count; c++) {
        int child_idx = job->children[c];
        rt->ctx->nodes[child_idx].deps_left--;
    }
}

static void* job_worker(void* arg) {
    ThreadArg* targ = (ThreadArg*)arg;
    RuntimeState* rt = targ->rt;
    int idx = targ->job_idx;
    free(targ);

    JobNode* job = &rt->ctx->nodes[idx];

    // 1. Занимаем слот выполнения (ограничение max_parallel)
    sem_wait(rt->limit_sem);

    pthread_mutex_lock(rt->lock);
    bool aborted = *(rt->has_error);
    pthread_mutex_unlock(rt->lock);

    int code = 0;
    if (!aborted) {
        printf("  [Старт] job_id=%d (барьер: %s) -> %s\n",
               job->id,
               job->barrier_idx >= 0 ? rt->ctx->barriers[job->barrier_idx].name : "нет",
               job->cmd);
        code = run_command(job, rt->lock);
        printf("  [Финиш] job_id=%d (код=%d)\n", job->id, code);
    }

    // 2. Освобождаем слот семафора ДО входа в барьер, чтобы не вызвать deadlock!
    sem_post(rt->limit_sem);

    if (code != 0) {
        pthread_mutex_lock(rt->lock);
        if (!*(rt->has_error)) {
            *(rt->has_error) = true;
            printf("  [АВАРИЯ] job_id=%d упал! Прерываем все запущенные джобы...\n", job->id);
            for (int i = 0; i < rt->ctx->nodes_count; i++) {
                pid_t active_pid = rt->ctx->nodes[i].pid;
                if (active_pid > 0) {
                    kill(-active_pid, SIGKILL);
                }
            }
        }
        pthread_cond_broadcast(rt->state_changed);
        pthread_mutex_unlock(rt->lock);
    }

    // 3. Если у джоба есть именованный барьер — ждём всех участников этой группы
    if (job->barrier_idx >= 0) {
        BarrierGroup* bg = &rt->ctx->barriers[job->barrier_idx];
        int res = pthread_barrier_wait(&bg->bar);

        // Ровно один поток (SERIAL_THREAD) после прохождения барьера открывает путь детям всех джобов группы
        if (res == PTHREAD_BARRIER_SERIAL_THREAD) {
            printf("  >>> [Барьер '%s'] Все %d джобов группы завершены! Разблокируем зависимых...\n",
                   bg->name, bg->count);
            pthread_mutex_lock(rt->lock);
            for (int i = 0; i < bg->count; i++) {
                unlock_children(rt, bg->job_indices[i]);
                (*(rt->completed_count))++;
            }
            pthread_cond_broadcast(rt->state_changed);
            pthread_mutex_unlock(rt->lock);
        }
    } else {
        // Барьера нет — сразу разблокируем своих детей
        pthread_mutex_lock(rt->lock);
        unlock_children(rt, idx);
        (*(rt->completed_count))++;
        pthread_cond_broadcast(rt->state_changed);
        pthread_mutex_unlock(rt->lock);
    }

    pthread_mutex_lock(rt->lock);
    (*(rt->active_threads))--;
    pthread_cond_broadcast(rt->state_changed);
    pthread_mutex_unlock(rt->lock);

    return NULL;
}

bool execute_dag(DagContext* ctx, int max_parallel) {
    // Инициализизация
    for (int b = 0; b < ctx->barriers_count; b++) {
        pthread_barrier_init(&ctx->barriers[b].bar, NULL, ctx->barriers[b].count);
    }

    sem_t limit_sem;
    sem_init(&limit_sem, 0, max_parallel);

    pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
    pthread_cond_t state_changed = PTHREAD_COND_INITIALIZER;
    int completed_count = 0;
    int active_threads = 0; // счётчик
    bool has_error = false;

    RuntimeState rt = {
        .ctx = ctx,
        .limit_sem = &limit_sem,
        .lock = &lock,
        .state_changed = &state_changed,
        .completed_count = &completed_count,
        .active_threads = &active_threads,
        .has_error = &has_error
    };

    pthread_mutex_lock(&lock);
    while (completed_count < ctx->nodes_count && !has_error) {
        // Запускаем все джобы, у которых все зависимости выполнены
        for (int i = 0; i < ctx->nodes_count; i++) {
            if (!ctx->nodes[i].started && ctx->nodes[i].deps_left == 0) {
                ctx->nodes[i].started = true;
                ThreadArg* targ = malloc(sizeof(ThreadArg));
                targ->rt = &rt;
                targ->job_idx = i;

                pthread_t tid;
                pthread_create(&tid, NULL, job_worker, targ);
                pthread_detach(tid);
                active_threads++;
            }
        }
        pthread_cond_wait(&state_changed, &lock);
    }
    while (active_threads > 0) {
        pthread_cond_wait(&state_changed, &lock);
    }
    pthread_mutex_unlock(&lock);

    // Освобождаем ресурсы синхронизации
    for (int b = 0; b < ctx->barriers_count; b++) {
        pthread_barrier_destroy(&ctx->barriers[b].bar);
    }
    sem_destroy(&limit_sem);
    pthread_mutex_destroy(&lock);
    pthread_cond_destroy(&state_changed);

    return !has_error;
}
