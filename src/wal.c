/*
 * wal.c - O log (write-ahead log) com group commit.
 *
 * Implemente todas as funções deste arquivo.
 *
 * VOCÊ DEVE ALTERAR ESTE ARQUIVO.
 */

#include <stdlib.h>
#include <string.h>
#include "wal.h"

void wal_init(wal_t *self, disk_t *disk)
{
    self->disk = disk;

    /* TODO: Adicionar código aqui se necessário! */
    pthread_mutex_init(&self->mutex, NULL);
    sem_init(&self->empty, 0, config.buffer_size);
    sem_init(&self->full, 0, 0);
    self->closed = 0;

    self->buffer = malloc(config.buffer_size * sizeof(log_record_t));

    self->count = 0;
    self->next_lsn = 0;
    
    self->durable_lsn = -1;
    self->waiters = NULL;

    plog("[wal] Initialized\n");
}

void wal_finalize(wal_t *self)
{
    /* TODO: Adicionar código aqui se necessário! */
    free(self->buffer); // libera a memória
    // destruir semaforos e mutex
    sem_destroy(&self->empty); 
    sem_destroy(&self->full);
    pthread_mutex_destroy(&self->mutex);

    plog("[wal] Finalized\n");
}

long wal_append(wal_t *self, const char *from, const char *to, int amount)
{
    /* TODO: Implementar! O código abaixo deve ser modificado! */
    sem_wait(&self->empty); // Quantos livres existe, desconta 1 e segue( se cheio, dorme ate o writer esvaziar)
    pthread_mutex_lock(&self->mutex);
    log_record_t *r = &self->buffer[self->count++]; // avança pra proxima linha do buffer
    r->lsn = self->next_lsn++;
    strncpy(r->from, from, KEY_LEN);
    strncpy(r->to, to, KEY_LEN);
    r->amount = amount;
    long lsn = r->lsn;
    pthread_mutex_unlock(&self->mutex);
    sem_post(&self->full);
    return lsn;
}

void wal_wait_durable(wal_t *self, long lsn)
{
    /* TODO: Implementar! */
    pthread_mutex_lock(&self->mutex);
    if(self->durable_lsn >= lsn){
        pthread_mutex_unlock(&self->mutex);
        return;
    }

    waiter_t w;
    w.lsn = lsn;
    sem_init(&w.sem, 0, 0);
    w.next = self->waiters; // apontar pro antigo primeiro
    self->waiters = &w; // agora é o primeiro

    pthread_mutex_unlock(&self->mutex);
    sem_wait(&w.sem); // dorme ate o writer acordar
    sem_destroy(&w.sem);
}

void * wal_writer_run(void *arg)
{
    wal_t *self = (wal_t *) arg;

    plog("[wal] Log writer is now running!\n");

    /* TODO: Implementar! Enquanto o log não for encerrado, retire todos os
       registros disponíveis no buffer e grave-os com disk_write_batch(). */
    
    log_record_t *local = malloc(config.buffer_size *sizeof(log_record_t));

    while(1) {

        sem_wait(&self->full); // dorme

        pthread_mutex_lock(&self->mutex);

        unsigned int n = self->count;
        if(n == 0 && self->closed){ // nada pendente
            pthread_mutex_unlock(&self->mutex);
            break;
        }
        memcpy(local, self->buffer, n*sizeof(log_record_t));
        self->count = 0;
        pthread_mutex_unlock(&self->mutex);

        // semaforos
        for(unsigned int i = 1; i< n; i++)
            sem_wait(&self->full);
        for(unsigned int i = 0; i< n; i++)
            sem_post(&self->empty);

        // Gravar no disco
        disk_write_batch(self->disk, local, n);

        pthread_mutex_lock(&self->mutex);

        self->durable_lsn = local[n-1].lsn; 
        waiter_t **pp = &self->waiters;
        while(*pp != NULL){
            waiter_t *w = *pp;
        if(w->lsn <= self->durable_lsn){
            *pp = w->next;
            sem_post(&w->sem);
        } else {
            pp = &w->next;
        }
    }
        pthread_mutex_unlock(&self->mutex);


    }

    free(local);

    plog("[wal] Log writer has finished!\n");
    return NULL;
}

// Nova função criada
void wal_close(wal_t *self){
    pthread_mutex_lock(&self->mutex);
    self->closed = 1;
    pthread_mutex_unlock(&self->mutex);
    sem_post(&self->full); // Liberar o acesso e acordar as threads que estiverem dormindo, nesse caso, o writer
}