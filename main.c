#include <stdio.h>
#include <stdlib.h>
#include "dag.h"

int main(int argc, char* argv[]) {
    if (argc < 3) {
        printf("Использование: %s <путь_к_json> <макс_параллельных_джобов>\n", argv[0]);
        return 1;
    }

    int max_parallel = atoi(argv[2]);
    if (max_parallel <= 0) {
        printf("Ошибка: лимит параллельности должен быть >= 1\n");
        return 1;
    }

    DagContext* ctx = load_dag_from_json(argv[1]);
    if (!ctx) return 1;

    if (!validate_dag(ctx)) {
        free_dag(ctx);
        return 1;
    }
    printf("[OK] DAG проверен (узлов: %d, барьеров: %d). Запускаем...\n\n",
           ctx->nodes_count, ctx->barriers_count);

    if (execute_dag(ctx, max_parallel)) {
        printf("\n[УСПЕХ] Все джобы успешно выполнены!\n");
    } else {
        printf("\n[ПРОВАЛ] Выполнение прервано из-за ошибки джоба.\n");
    }

    free_dag(ctx);
    return 0;
}
