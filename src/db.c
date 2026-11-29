/*
 * db.c - O banco: consultas, transferências e snapshots.
 *
 * Implemente as funções de sincronização (db_acquire_*, db_release_*,
 * db_snapshot_begin/end). As operações db_get, db_transfer e db_snapshot, no
 * final do arquivo, já estão prontas e NÃO devem ser alteradas.
 *
 * VOCÊ DEVE ALTERAR ESTE ARQUIVO.
 */

#include <stdlib.h>
#include "db.h"

void db_init(db_t *self, wal_t *wal)
{
    /* Cria as contas (NÃO ALTERE!). */
    char key[KEY_LEN];
    self->wal = wal;
    table_init(&self->table, config.accounts);
    for (unsigned int i = 0; i < config.accounts; i++) {
        account_key(i, key);
        table_insert(&self->table, key, INITIAL_BALANCE);
    }

    //novo
    self->n_parts = config.partitions;                           // uma cópia do valor da opção -s que você passa na linha de comando
    self->parts = malloc(self->n_parts * sizeof(partition_t));   // o resultado é um vetor
    for (unsigned int i = 0; i < self->n_parts; i++)             // inicializa as travas prontas de cada parts
    {
        pthread_mutex_init(&self->parts[i].readers_mutex, NULL);
        self->parts[i].readers = 0;                         //começa sem nenhum leitor
        sem_init(&self->parts[i].gate, 0, 1);               //inicializa "aberta"
        sem_init(&self->parts[i].room_empty, 0, 1);         //inicialmente a partição não está ocupada
    }

    /* TODO: Adicionar código aqui se necessário! */

    plog("[db] Initialized\n");
}

void db_finalize(db_t *self)
{
    //o contrario do init, na ordem inversa 
    for (unsigned int i = 0; i < self->n_parts; i++)
    {
        pthread_mutex_destroy(&self->parts[i].readers_mutex);
        sem_destroy(&self->parts[i].gate);
        sem_destroy(&self->parts[i].room_empty);
    }
    free(self->parts);

    /* TODO: Adicionar código aqui se necessário! */

    table_finalize(&self->table);
    plog("[db] Finalized\n");
}

void db_acquire_read(db_t *self, const char *key)
{
    partition_t *p = &self->parts[db_partition_of(self, key)];      //pega o endereço da partiçao com o indice calculado nessa funcao

    sem_wait(&p->gate);     // espera se algum escritor estiver segurando o gate (referente ao db acquire pair)
    sem_post(&p->gate);     // devolve o gate na hora para os próximos

    //um leitor por vez para o contador e verificação
    pthread_mutex_lock(&p->readers_mutex);
    p->readers++;
    if (p->readers == 1)            //se for o primeiro leitor, ele confirma que a sala está ocupada
        sem_wait(&p->room_empty);   //de 1 pra 0
    pthread_mutex_unlock(&p->readers_mutex);

    /* TODO: Implementar! */
}

void db_release_read(db_t *self, const char *key)
{
    partition_t *p = &self->parts[db_partition_of(self, key)];

    //um leitor por vez para o contador e verificação
    pthread_mutex_lock(&p->readers_mutex);
    p->readers--;
    if (p->readers == 0)            // o ultimo leitor libera a sala
        sem_post(&p->room_empty);
    pthread_mutex_unlock(&p->readers_mutex);


    /* TODO: Implementar! */
}

void db_acquire_pair(db_t *self, const char *from, const char *to)
{
    /* TODO: Implementar! */
    unsigned int a = db_partition_of(self, from); // pega a particao do from da tabela hash
    unsigned int b = db_partition_of(self, to); // peha a particao do to da tabela hash

    if(a == b){ // Se estiver na mesa particao ele so trava uma vez
        sem_wait(&self->parts[a].gate); // decrementa o semaforo e fecha o portao( vai de 1 a 0). que chega depois fica esperando
        sem_wait(&self->parts[a].room_empty); // a sala nao vai estar mais vazia
        return;
    }
    if(a>b){ // garante que a<b, ou seja, a ordem seja crescente
        // isso impede deadlock de espera cicular em que um tranfere pro outro
        unsigned int t = a;
        a = b;
        b = t;
    }
    sem_wait(&self->parts[a].gate); // fecha o portao de a
    sem_wait(&self->parts[a].room_empty); // sala nao vazia
    sem_wait(&self->parts[b].gate); // fecha o portao de b
    sem_wait(&self->parts[b].room_empty); // sala nao vazia da particao
    
}

void db_release_pair(db_t *self, const char *from, const char *to)
{
    /* TODO: Implementar! */
     unsigned int a = db_partition_of(self, from); // pega a particao do from da tabela hash
    unsigned int b = db_partition_of(self, to); // peha a particao do to da tabela hash
    sem_post(&self->parts[a].room_empty); // adiciona 1 a particao porque agora a sala vai estar vazia de novo
    sem_post(&self->parts[a].gate); // reabre oo portao
    if(a != b){ // se eles forem diferentes, é seguro fazer o sem_post na particao b
        sem_post(&self->parts[b].room_empty); // agr a sala ta vazia
        sem_post(&self->parts[b].gate); // abre o portao
    }
}

void db_snapshot_begin(db_t *self)
{
    //essa funcao serve para congelar tudo para fazerem a cópia dos saldos (essa parte ja vem pronta)
    for (unsigned int i = 0; i < self->n_parts; i++) {
        sem_wait(&self->parts[i].gate);             // fecha o gate, e ninguém novo entra naquela partição
        sem_wait(&self->parts[i].room_empty);       // espera quem já tava lá dentro sair (leitores e transferências acontecendo)
    }
    // tem que ser em ordem crescente, seguindo que as transferencias travam as contas nessa ordem tmb
    // entao nao causa deadlock

    /* TODO: Implementar! */
}

void db_snapshot_end(db_t *self)
{
    //libera o congelamento, devolve a sala livre e o gate aberto
    for (unsigned int i = 0; i < self->n_parts; i++) {
    sem_post(&self->parts[i].room_empty);
    sem_post(&self->parts[i].gate);
}
    /* TODO: Implementar! */
}

/* --------------------------------------------------------- */
/* ATENÇÃO: Não será necessário modificar as funções abaixo! */
/* --------------------------------------------------------- */

unsigned int db_partition_of(db_t *self, const char *key)
{
    return table_hash(key) % config.partitions;
}

int db_get(db_t *self, const char *key)
{
    db_acquire_read(self, key);
    int balance = table_get(&self->table, key);
    db_release_read(self, key);
    return balance;
}

long db_transfer(db_t *self, const char *from, const char *to, int amount)
{
    long lsn = -1;

    /* Trava as duas contas e, se houver saldo, transfere e registra no log. */
    db_acquire_pair(self, from, to);
    if (table_get(&self->table, from) >= amount) {
        table_add(&self->table, from, -amount);
        table_add(&self->table, to, amount);
        lsn = wal_append(self->wal, from, to, amount);
    }
    db_release_pair(self, from, to);

    /* Só confirma ao cliente depois que o registro estiver em disco. */
    if (lsn >= 0)
        wal_wait_durable(self->wal, lsn);

    return lsn;
}

double db_snapshot(db_t *self, int *balances)
{
    double start = now_ms();
    db_snapshot_begin(self);
    double waited = now_ms() - start;

    for (unsigned int i = 0; i < table_size(&self->table); i++)
        balances[i] = table_value_at(&self->table, i);

    db_snapshot_end(self);
    return waited;
}
