#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <omp.h>

#define MAX_LINES 10
#define MAX_LEN 200

char queue[MAX_LINES][MAX_LEN];
int front = 0, rear = 0;
int total_tokens = 0;
int producers_finished = 0;
omp_lock_t lock;

int main() {
    int num_producers = 1;
    int num_consumers = 3;
    int total_threads = num_producers + num_consumers;

    FILE *fp = fopen("data.txt", "r");
    if (fp == NULL) {
        printf("File not found!\n");
        return 1;
    }

    omp_set_num_threads(total_threads);
    omp_init_lock(&lock);

    #pragma omp parallel
    {
        int id = omp_get_thread_num();


        if (id < num_producers) {
            while (1) {
                char line[MAX_LEN] = "";
                int got_line = 0;

                #pragma omp critical(file_io)
                {
                    if (fgets(line, MAX_LEN, fp) != NULL) got_line = 1;
                }

                if (!got_line) break;

                int added = 0;
                while (!added) {
                    omp_set_lock(&lock);
                    if (rear < MAX_LINES) {
                        strcpy(queue[rear++], line);
                        added = 1;
                    }
                    omp_unset_lock(&lock);
                }
            }
            #pragma omp atomic
            producers_finished++;
        }

        else {
            while (1) {
                char line[MAX_LEN] = "";
                int found_work = 0;

                omp_set_lock(&lock);
                if (front < rear) {
                    strcpy(line, queue[front++]);
                    found_work = 1;
                }
                omp_unset_lock(&lock);

                if (found_work) {
                    char *saveptr;
                    char *token = strtok_r(line, " \n", &saveptr);
                    while (token != NULL) {
                        #pragma omp critical(print_output)
                        printf("Consumer Thread %d: %s\n", id, token);
                        #pragma omp atomic
                        total_tokens++;
                        token = strtok_r(NULL, " \n", &saveptr);
                    }
                } else if (producers_finished >= num_producers) {
                    break;
                }
            }
        }
    }

    printf("\nTotal Tokens = %d\n", total_tokens);
    fclose(fp);
    omp_destroy_lock(&lock);
    return 0;
}
