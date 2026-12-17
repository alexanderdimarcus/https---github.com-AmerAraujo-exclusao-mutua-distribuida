import json
import socket
import threading
import time


class Comunicacao:
    def __init__(self, meu_id, enderecos, ao_receber, tentativas=50, espera=0.2):
        self.meu_id = meu_id
        self.enderecos = enderecos
        self.ao_receber = ao_receber
        self.tentativas = tentativas
        self.espera = espera
        self._conexoes = {}
        self._travas = {i: threading.Lock() for i in enderecos}
        self._servidor = None
        self._rodando = False

    # ----------------------------- servidor ----------------------------- #
    def iniciar(self):
        host, porta = self.enderecos[self.meu_id]
        self._servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._servidor.bind((host, porta))
        self._servidor.listen()
        self._rodando = True
        threading.Thread(target=self._aceitar, daemon=True).start()

    def _aceitar(self):
        while self._rodando:
            try:
                conexao, _ = self._servidor.accept()
            except OSError:
                return
            threading.Thread(target=self._ler, args=(conexao,), daemon=True).start()

    def _ler(self, conexao):
        with conexao, conexao.makefile("r", encoding="utf-8") as arquivo:
            for linha in arquivo:
                linha = linha.strip()
                if linha:
                    self.ao_receber(json.loads(linha))

    # ------------------------------ cliente ----------------------------- #
    def _conectar(self, id_destino):
        host, porta = self.enderecos[id_destino]
        for _ in range(self.tentativas):
            try:
                return socket.create_connection((host, porta), timeout=5)
            except OSError:
                time.sleep(self.espera)
        raise ConnectionError(f"Não consegui conectar no processo {id_destino}")

    def enviar(self, id_destino, msg):
        dados = (json.dumps(msg) + "\n").encode("utf-8")
        with self._travas[id_destino]:
            for tentativa in range(2):
                if id_destino not in self._conexoes:
                    self._conexoes[id_destino] = self._conectar(id_destino)
                try:
                    self._conexoes[id_destino].sendall(dados)
                    return
                except OSError:
                    self._conexoes.pop(id_destino).close()
                    if tentativa == 1:
                        raise

    def encerrar(self):
        self._rodando = False
        for conexao in self._conexoes.values():
            try:
                conexao.close()
            except OSError:
                pass
        if self._servidor:
            self._servidor.close()


def carregar_enderecos(caminho_config):
    """Lê o config.json e devolve {id: (host, porta)}."""
    with open(caminho_config, encoding="utf-8") as f:
        config = json.load(f)
    return {p["id"]: (p["host"], p["porta"]) for p in config["processos"]}
