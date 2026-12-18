#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "dag.h"
#include <cjson/cJSON.h>

static char* read_file(const char* filename) {
    FILE* f = fopen(filename, "rb");
    if (!f) return NULL;
    fseek(f, 0, SEEK_END);
    long len = ftell(f);
    rewind(f);
    char* buf = malloc(len + 1);
    if (buf) {
        fread(buf, 1, len, f);
        buf[len] = '\0';
    }
    fclose(f);
    return buf;
}

static int find_job_idx(JobNode* nodes, int count, int id) {
    for (int i = 0; i < count; i++) {
        if (nodes[i].id == id) return i;
    }
    return -1;
}

static int get_or_create_barrier(DagContext* ctx, const char* name) {
    for (int i = 0; i < ctx->barriers_count; i++) {
        if (strcmp(ctx->barriers[i].name, name) == 0) return i;
    }
    int idx = ctx->barriers_count++;
    ctx->barriers = realloc(ctx->barriers, sizeof(BarrierGroup) * ctx->barriers_count);
    ctx->barriers[idx].name = strdup(name);
    ctx->barriers[idx].job_indices = NULL;
    ctx->barriers[idx].count = 0;
    return idx;
}

void free_dag(DagContext* ctx) {
    if (!ctx) return;
    for (int i = 0; i < ctx->nodes_count; i++) {
        free(ctx->nodes[i].cmd);
        free(ctx->nodes[i].parents);
        free(ctx->nodes[i].children);
    }
    free(ctx->nodes);

    for (int i = 0; i < ctx->barriers_count; i++) {
        free(ctx->barriers[i].name);
        free(ctx->barriers[i].job_indices);
    }
    free(ctx->barriers);
    free(ctx);
}

DagContext* load_dag_from_json(const char* filename) {
    char* text = read_file(filename);
    if (!text) {
        printf("[Parser] Не удалось открыть файл: %s\n", filename);
        return NULL;
    }

    cJSON* root = cJSON_Parse(text);
    free(text);
    if (!root) {
        printf("[Parser] Ошибка синтаксиса JSON\n");
        return NULL;
    }

    cJSON* jobs_arr = cJSON_GetObjectItemCaseSensitive(root, "jobs");
    int count = cJSON_GetArraySize(jobs_arr);
    if (!cJSON_IsArray(jobs_arr) || count == 0) {
        printf("[Parser] Массив 'jobs' пуст или отсутствует\n");
        cJSON_Delete(root);
        return NULL;
    }

    DagContext* ctx = calloc(1, sizeof(DagContext));
    ctx->nodes = calloc(count, sizeof(JobNode));
    ctx->nodes_count = count;

    // Проход 1 читаем узлы и и барьеры в них
    for (int i = 0; i < count; i++) {
        cJSON* item = cJSON_GetArrayItem(jobs_arr, i);
        cJSON* id = cJSON_GetObjectItemCaseSensitive(item, "id");
        cJSON* cmd = cJSON_GetObjectItemCaseSensitive(item, "cmd");
        cJSON* bar = cJSON_GetObjectItemCaseSensitive(item, "barrier");

        if (!cJSON_IsNumber(id) || find_job_idx(ctx->nodes, i, id->valueint) != -1) {
            printf("[Parser] Некорректный или дублирующийся ID\n");
            free_dag(ctx);
            cJSON_Delete(root);
            return NULL;
        }
        ctx->nodes[i].id = id->valueint;
        ctx->nodes[i].cmd = cJSON_IsString(cmd) ? strdup(cmd->valuestring) : strdup("echo empty");

        if (cJSON_IsString(bar) && strlen(bar->valuestring) > 0) {
            int b_idx = get_or_create_barrier(ctx, bar->valuestring);
            ctx->nodes[i].barrier_idx = b_idx;

            BarrierGroup* bg = &ctx->barriers[b_idx];
            bg->job_indices = realloc(bg->job_indices, sizeof(int) * (bg->count + 1));
            bg->job_indices[bg->count++] = i;
        } else {
            ctx->nodes[i].barrier_idx = -1;
        }
    }

    // Проход 2 строим связи
    for (int i = 0; i < count; i++) {
        cJSON* item = cJSON_GetArrayItem(jobs_arr, i);
        cJSON* deps = cJSON_GetObjectItemCaseSensitive(item, "depends_on");
        if (!cJSON_IsArray(deps)) continue;

        int d_count = cJSON_GetArraySize(deps);
        for (int j = 0; j < d_count; j++) {
            cJSON* dep_item = cJSON_GetArrayItem(deps, j);
            if (!cJSON_IsNumber(dep_item)) {
                printf("[Parser] Ошибка: в depends_on узла %d указано не число\n", ctx->nodes[i].id);
                free_dag(ctx);
                cJSON_Delete(root);
                return NULL;
            }
            int dep_id = dep_item->valueint;
            int p_idx = find_job_idx(ctx->nodes, count, dep_id);
            if (p_idx == -1) {
                printf("[Parser] Узел %d ссылается на несуществующий id=%d\n", ctx->nodes[i].id, dep_id);
                free_dag(ctx);
                cJSON_Delete(root);
                return NULL;
            }

            ctx->nodes[i].parents = realloc(ctx->nodes[i].parents, sizeof(int) * (ctx->nodes[i].parents_count + 1));
            ctx->nodes[i].parents[ctx->nodes[i].parents_count++] = p_idx;

            ctx->nodes[p_idx].children = realloc(ctx->nodes[p_idx].children, sizeof(int) * (ctx->nodes[p_idx].children_count + 1));
            ctx->nodes[p_idx].children[ctx->nodes[p_idx].children_count++] = i;
        }
        ctx->nodes[i].deps_left = ctx->nodes[i].parents_count;
    }

    cJSON_Delete(root);
    return ctx;
}
