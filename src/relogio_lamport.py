import threading


class RelogioLamport:
    def __init__(self, valor_inicial: int = 0):
        self._valor = valor_inicial
        self._trava = threading.Lock()

    def tick(self) -> int:
        with self._trava:
            self._valor += 1
            return self._valor

    def atualizar(self, recebido: int) -> int:
        with self._trava:
            self._valor = max(self._valor, recebido) + 1
            return self._valor

    @property
    def valor(self) -> int:
        with self._trava:
            return self._valor
