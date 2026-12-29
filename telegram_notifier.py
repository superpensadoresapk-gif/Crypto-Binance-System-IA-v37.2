"""
Telegram Notifier - Envía alertas de señales a Telegram
"""
import logging
import requests
from typing import Optional
from trading_engine import TradeSignal
logger = logging.getLogger('TelegramNotifier')

class TelegramNotifier:
    """Envía señales de trading a canal/grupo de Telegram."""
    API_URL = 'https://api.telegram.org/bot{token}/sendMessage'

    def __init__(self, bot_token: str='', chat_id: str=''):
        self.bot_token = bot_token
        self.chat_id = chat_id

    @property
    def enabled(self) -> bool:
        """Se evalúa en cada uso: el panel puede configurar Telegram con el bot en marcha."""
        return bool(self.bot_token and self.chat_id)

    def send_signal(self, signal: TradeSignal) -> bool:
        if not self.enabled:
            return False
        direction_emoji = '🟢' if signal.direction.value == 'BUY' else '🔴'
        strength_emoji = '⭐⭐' if signal.strength.value == 'CONFIRMADA' else '⭐'
        msg = f'{direction_emoji} *{signal.direction.value}* {strength_emoji} *{signal.strength.value}*\n━━━━━━━━━━━━━━━━━━━━\n📊 Par: `{signal.symbol}`\n📈 Mercado: `{signal.market_type}`\n💰 Entrada: `${signal.entry_price:.6f}`\n🎯 TP: `${signal.take_profit:.6f}`\n🛑 SL: `${signal.stop_loss:.6f}`\n📐 R/R: `{signal.risk_reward:.2f}`\n━━━━━━━━━━━━━━━━━━━━\n🤖 IA: `{signal.neural_confidence:.1f}%` | 📊 Técnico: `{signal.technical_confidence:.1f}%`\n📈 Combinado: `{signal.combined_score:.1f}%`\n━━━━━━━━━━━━━━━━━━━━\n✅ Condiciones:\n'
        for c in signal.conditions[:5]:
            msg += f'  • {c}\n'
        msg += f"⏰ `{signal.timestamp.strftime('%Y-%m-%d %H:%M UTC')}`"
        return self._send(msg)

    def send_trade_opened(self, symbol: str, side: str, entry: float, sl: float, tp: float, qty: float, market: str) -> bool:
        emoji = '🟢' if side == 'BUY' else '🔴'
        msg = f'{emoji} *TRADE ABIERTO* — `{symbol}`\nLado: `{side}` | Mercado: `{market}`\nEntrada: `${entry:.6f}` | Qty: `{qty}`\nTP: `${tp:.6f}` | SL: `${sl:.6f}`'
        return self._send(msg)

    def send_trade_closed(self, symbol: str, reason: str, pnl_usdt: float, pnl_pct: float) -> bool:
        emoji = '✅' if pnl_usdt > 0 else '❌'
        msg = f'{emoji} *TRADE CERRADO* — `{symbol}`\nRazón: `{reason}`\nPnL: `{pnl_usdt:+.4f} USDT` (`{pnl_pct:+.2f}%`)'
        return self._send(msg)

    def send_message(self, text: str) -> bool:
        return self._send(text)

    def _send(self, text: str) -> bool:
        if not self.enabled:
            return False
        try:
            url = self.API_URL.format(token=self.bot_token)
            resp = requests.post(url, json={'chat_id': self.chat_id, 'text': text, 'parse_mode': 'Markdown'}, timeout=10)
            if resp.status_code == 200:
                return True
            logger.warning(f'Telegram error {resp.status_code}: {resp.text[:100]}')
        except Exception as e:
            logger.error(f'Telegram send error: {e}')
        return False
