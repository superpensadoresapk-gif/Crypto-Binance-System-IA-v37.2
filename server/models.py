from pydantic import BaseModel
from typing import Optional


class HeartbeatRequest(BaseModel):
    license_key: str
    hwid: str
    firma: str


class BalanceInicioRequest(BaseModel):
    license_key: str
    hwid: str
    saldo: float
    firma: str


class BalanceFinRequest(BaseModel):
    license_key: str
    hwid: str
    saldo: float
    firma: str
    total_trades:    Optional[int]   = None
    trades_ganados:  Optional[int]   = None
    trades_perdidos: Optional[int]   = None


class AdminLoginRequest(BaseModel):
    username: str
    password: str


class CrearUsuarioRequest(BaseModel):
    nombre: str
    email: str
    dias_licencia: int = 30
    notas: Optional[str] = ""


class ActivarLicenciaRequest(BaseModel):
    dias: int = 30


class MarcarPagadoRequest(BaseModel):
    notas: Optional[str] = ""
