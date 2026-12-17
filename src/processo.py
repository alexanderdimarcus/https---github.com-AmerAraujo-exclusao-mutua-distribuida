import argparse
import random
import sys
import threading
import time
from pathlib import Path

from src.comunicacao import Comunicacao, carregar_enderecos
from src.recurso_compartilhado import incrementar_contador, zerar_contador
from src.registro import preparar_log, registrar
from src.relogio_lamport import RelogioLamport
from src.ricart_agrawala import RicartAgrawala

RAIZ = Path(__file__).resolve().parent.parent


def ler_argumentos(argv=None):
    p = argparse.ArgumentParser(description="Processo de exclusão mútua distribuída")
    p.add_argument("--id", type=int, required=True, help="id deste processo")
    p.add_argument("--config", default=str(RAIZ / "config.json"))
    p.add_argument("--acessos", type=int, default=5, help="quantas vezes entrar na seção crítica")
    p.add_argument("--espera", type=float, default=0.2, help="segundos dentro da seção crítica")
    p.add_argument("--pausa-max", type=float, default=0.3, help="pausa aleatória máxima entre acessos")
    p.add_argument("--contador", default=str(RAIZ / "dados" / "contador.txt"))
    p.add_argument("--log", default=str(RAIZ / "logs" / "acessos.csv"))
    p.add_argument("--inicio", type=float, default=None,
                   help="instante (time.time) para todos começarem juntos")
    p.add_argument("--sem-exclusao", action="store_true",
                   help="NÃO usa o algoritmo (para mostrar a condição de corrida)")
    p.add_argument("--semente", type=int, default=None)
    return p.parse_args(argv)


def mostrar(meu_id, texto):
    hora = time.strftime("%H:%M:%S")
    sys.stdout.write(f"{hora} [P{meu_id}] {texto}\n")
    sys.stdout.flush()


def main(argv=None):
    args = ler_argumentos(argv)
    meu_id = args.id
    aleatorio = random.Random(args.semente if args.semente is not None else meu_id * 1000 + int(time.time()))

    if not Path(args.contador).exists():
        zerar_contador(args.contador)
    if not Path(args.log).exists():
        preparar_log(args.log)

    enderecos = carregar_enderecos(args.config)
    if meu_id not in enderecos:
        sys.exit(f"Id {meu_id} não está no {args.config}")
    outros = [i for i in enderecos if i != meu_id]

    relogio = RelogioLamport()
    terminaram = set()
    todos_terminaram = threading.Event()
    trava_fim = threading.Lock()
    algoritmo = None

    def ao_receber(msg):
        if msg["tipo"] == "FIM":
            relogio.atualizar(msg["timestamp"])
            with trava_fim:
                terminaram.add(msg["remetente"])
                if terminaram >= set(outros):
                    todos_terminaram.set()
        else:
            algoritmo.ao_receber(msg)

    rede = None
    if not args.sem_exclusao:
        rede = Comunicacao(meu_id, enderecos, ao_receber)
        algoritmo = RicartAgrawala(meu_id, outros, relogio, rede.enviar)
        rede.iniciar()
        mostrar(meu_id, f"ouvindo em {enderecos[meu_id][0]}:{enderecos[meu_id][1]}")
    else:
        mostrar(meu_id, "MODO SEM EXCLUSÃO MÚTUA (sem algoritmo, só para comparação)")

    if args.inicio:
        time.sleep(max(0.0, args.inicio - time.time()))

    for n in range(1, args.acessos + 1):
        time.sleep(aleatorio.uniform(0, args.pausa_max))

        if args.sem_exclusao:
            ts_entrada = relogio.tick()
        else:
            mostrar(meu_id, f"pedindo acesso #{n}")
            ts_entrada = algoritmo.pedir_acesso(timeout=120)

        # SEÇÃO CRÍTICA
        registrar(args.log, meu_id, "ENTRADA", ts_entrada, "")
        mostrar(meu_id, f">>> ENTROU na seção crítica (acesso #{n}, Lamport {ts_entrada})")
        antes, depois = incrementar_contador(args.contador, args.espera)
        ts_saida = relogio.tick()
        registrar(args.log, meu_id, "SAIDA", ts_saida, depois)
        mostrar(meu_id, f"<<< SAIU da seção crítica (contador {antes} -> {depois})")

        if not args.sem_exclusao:
            algoritmo.liberar_acesso()

    if rede:
        mostrar(meu_id, "terminei meus acessos; aguardando os outros terminarem")
        for destino in outros:
            rede.enviar(destino, {"tipo": "FIM", "remetente": meu_id,
                                  "timestamp": relogio.tick()})
        if outros and not todos_terminaram.wait(timeout=300):
            mostrar(meu_id, "AVISO: nem todos avisaram FIM a tempo")
        time.sleep(0.3)
        rede.encerrar()
    mostrar(meu_id, "encerrado")


if __name__ == "__main__":
    main()
