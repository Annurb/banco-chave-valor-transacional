/*
 * wal.c - O log (write-ahead log) com group commit.
 *
 * Implemente todas as funções deste arquivo.
 *
 * VOCÊ DEVE ALTERAR ESTE ARQUIVO.
 */

/*
 * ============================================================================
 * RESUMO GERAL (a "metáfora do ônibus")
 * ============================================================================
 *  - Clientes   = passageiros: colocam o registro da transferência no buffer.
 *  - Buffer     = assentos do ônibus (B lugares, opção -b).
 *  - Writer     = motorista (UMA thread): leva todos os registros de uma vez
 *                 para o disco (group commit), em vez de um fsync por registro.
 *  - LSN        = número de série/senha de cada registro (0, 1, 2, ...).
 *
 *  Sincronização usada:
 *   - empty (semáforo): conta VAGAS LIVRES no buffer. wal_append espera aqui.
 *   - full  (semáforo): conta REGISTROS no buffer.  O writer espera aqui.
 *   - mutex: protege buffer, count, next_lsn, durable_lsn, waiters e closed.
 *   - waiter_t (lista + semáforo privado): cada cliente dorme no seu semáforo
 *     até o seu LSN ficar durável.
 * ============================================================================
 */

#include <stdlib.h>
#include <string.h>
#include "wal.h"

/*
 * wal_init

 * Prepara o log: cria o mutex e os semáforos, aloca o buffer com capacidade para config.buffer_size registros e zera os contadores.
 */
void wal_init(wal_t *self, disk_t *disk)
{
    self->disk = disk;

    /* TODO: Adicionar código aqui se necessário! */
    pthread_mutex_init(&self->mutex, NULL);        // mutex que protege os dados compartilhados do log
    sem_init(&self->empty, 0, config.buffer_size); // começa com B vagas livres
    sem_init(&self->full, 0, 0);                   // começa com 0 registros no buffer
    self->closed = 0;                              // servidor ainda não está encerrando

    self->buffer = malloc(config.buffer_size * sizeof(log_record_t)); // os "assentos" do ônibus

    self->count = 0;           // nenhum registro no buffer
    self->next_lsn = 0;        // o primeiro registro receberá o LSN 0

    self->durable_lsn = -1;    // -1 = nenhum registro gravado em disco ainda
    self->waiters = NULL;      // ninguém esperando durabilidade ainda

    plog("[wal] Initialized\n");
}

/*
 * wal_finalize

 * Desfaz o que o wal_init fez: libera o buffer e destrói semáforos e mutex.
 */
void wal_finalize(wal_t *self)
{
    /* TODO: Adicionar código aqui se necessário! */
    free(self->buffer); // libera a memória do buffer
    // destruir semáforos e mutex
    sem_destroy(&self->empty);
    sem_destroy(&self->full);
    pthread_mutex_destroy(&self->mutex);

    plog("[wal] Finalized\n");
}

/*
 * wal_append

  Coloca o registro da transferência no buffer e devolve o LSN dele.
  Se o buffer estiver cheio, dorme até o writer abrir vagas.
  É chamada COM as contas travadas (em db_transfer) para que a ordem dos LSNs
  seja a mesma ordem em que as transferências foram aplicadas.
 */
long wal_append(wal_t *self, const char *from, const char *to, int amount)
{
    /* TODO: Implementar! O código abaixo deve ser modificado! */

    // Reserva uma vaga. Fica ANTES do mutex: nunca dormir segurando o mutex,
    // senão o writer não conseguiria entrar para esvaziar o buffer (deadlock).
    // empty--: se estava em 0 (buffer cheio), dorme até o writer dar sem_post.
    sem_wait(&self->empty);

    pthread_mutex_lock(&self->mutex); // um cliente por vez mexe no buffer

    log_record_t *r = &self->buffer[self->count++]; // pega o próximo slot livre e avança o contador
    r->lsn = self->next_lsn++;  // LSN atribuído DENTRO do mutex: slot e LSN andam juntos,
                                // então a ordem do buffer é a ordem dos LSNs
    strncpy(r->from, from, KEY_LEN); // conta de origem
    strncpy(r->to, to, KEY_LEN);     // conta de destino
    r->amount = amount;              // valor transferido
    long lsn = r->lsn;               // guarda o LSN numa variável local para devolver depois do unlock

    pthread_mutex_unlock(&self->mutex);

    sem_post(&self->full); // full++: avisa o writer "tem registro novo" (acorda ele se estiver dormindo)
    return lsn;
}

/*
 * wal_wait_durable  
    
    Só retorna quando o registro com esse LSN já estiver gravado em disco. É chamada SEM as contas travadas, para não segurar as partições durante os ms do fsync (o que atrapalharia os outros clientes e os lotes do group commit). Cada cliente entra numa lista (waiter_t) e dorme num semáforo só dele.
 */
void wal_wait_durable(wal_t *self, long lsn)
{
    /* TODO: Implementar! */
    pthread_mutex_lock(&self->mutex);

    // Se o meu registro já foi gravado, não precisa esperar nada.
    if (self->durable_lsn >= lsn) {
        pthread_mutex_unlock(&self->mutex);
        return;
    }

    // Ainda não foi gravado: coloca na lista de espera (ainda com o mutex para o writer não gravar e varrer a lista entre a checagem e o registro -> evita o "lost wakeup", em que dorme para sempre).
    waiter_t w;               // vive na pilha do cliente
    w.lsn = lsn;              // o LSN que esperado
    sem_init(&w.sem, 0, 0);   // semáforo privado, começa em 0 (sem_wait vai bloquear)
    w.next = self->waiters;   // aponta para o antigo primeiro da lista
    self->waiters = &w;       // agora é o primeiro

    pthread_mutex_unlock(&self->mutex); // solta o mutex ANTES de dormir
    sem_wait(&w.sem);         // dorme até o writer dar sem_post no meu semáforo
                              // (se o post vier antes deste wait, o semáforo guarda e eu passo direto)
    sem_destroy(&w.sem);      // acordei: meu registro está em disco
}

/*
 * wal_writer_run  

 * Função da thread de log. Em loop:
    1. dorme até haver registro (ou até o log ser fechado);
    2. copia TODOS os registros do buffer para um vetor local;
    3. ajusta os semáforos e libera as vagas ANTES de gravar;
    4. grava o lote no disco com UM fsync (group commit);
    5. atualiza durable_lsn e acorda os clientes cujo LSN já está durável.
  Termina quando o log foi fechado e não há mais nada no buffer.
 */
void * wal_writer_run(void *arg)
{
    wal_t *self = (wal_t *) arg;

    plog("[wal] Log writer is now running!\n");

    /* TODO: Implementar! Enquanto o log não for encerrado, retire todos os
       registros disponíveis no buffer e grave-os com disk_write_batch(). */

    // Cópia privada do lote: o buffer fica livre para novos registros
    // enquanto este lote está sendo gravado no disco.
    log_record_t *local = malloc(config.buffer_size * sizeof(log_record_t));

    while (1) {

        // Espera passiva (sem busy waiting): dorme enquanto o buffer está vazio.
        // Também é acordado pelo wal_close.
        sem_wait(&self->full);

        pthread_mutex_lock(&self->mutex);

        unsigned int n = self->count; // quantos registros existem agora no buffer
        if (n == 0 && self->closed) { // acordou pelo close e não há nada pendente -> termina
            pthread_mutex_unlock(&self->mutex);
            break;
        }
        memcpy(local, self->buffer, n * sizeof(log_record_t)); // leva TODOS os registros
        self->count = 0;                                       // buffer lógico fica vazio
        pthread_mutex_unlock(&self->mutex);

        // Cada registro deu um sem_post(full), mas o sem_wait lá em cima só
        // consumiu UM token. Consome os n-1 restantes, para manter
        // full == nº de registros no buffer (senão o writer acordaria depois
        // sem ter nada, gerando lotes vazios = espera ocupada disfarçada).
        for (unsigned int i = 1; i < n; i++)
            sem_wait(&self->full);
        // Devolve as n vagas ANTES de gravar: os registros já foram copiados,
        // então os clientes podem enfileirar o próximo lote durante o fsync.
        for (unsigned int i = 0; i < n; i++)
            sem_post(&self->empty);

        // Grava o lote no disco (fsync lento). Só esta thread chama a função.
        disk_write_batch(self->disk, local, n);

        pthread_mutex_lock(&self->mutex);

        // O último registro do lote tem o maior LSN: tudo até ele está durável.
        self->durable_lsn = local[n - 1].lsn;

        // Percorre a lista de espera. pp aponta para "quem aponta para w",
        // o que permite remover um nó no meio da lista.
        waiter_t **pp = &self->waiters;
        while (*pp != NULL) {
            waiter_t *w = *pp;
            if (w->lsn <= self->durable_lsn) { // o registro desse cliente já está em disco
                *pp = w->next;                 // tira da lista (lê o next ANTES do post,
                                               // pois depois o cliente acorda e w some da pilha)
                sem_post(&w->sem);             // acorda o cliente
            } else {
                pp = &w->next;                 // ainda não: segue para o próximo da lista
            }
        }
        pthread_mutex_unlock(&self->mutex);
    }

    free(local); // libera o vetor local

    plog("[wal] Log writer has finished!\n");
    return NULL;
}

/*
 * wal_close  (função nova)

    Avisa que o log vai ser encerrado e acorda o writer, que pode estar dormindo em sem_wait(full) esperando registros que nunca chegarão. Chamada por server_shutdown(), depois que todos os clientes terminaram.
 */
void wal_close(wal_t *self)
{
    pthread_mutex_lock(&self->mutex);
    self->closed = 1; // o writer vai ver isso e sair quando o buffer estiver vazio
    pthread_mutex_unlock(&self->mutex);
    sem_post(&self->full); // acorda o writer (que está dormindo em sem_wait(full))
}