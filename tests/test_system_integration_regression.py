"""Integración causal y recuperación con transporte nativo falso SOLO en tests."""
from datetime import datetime,timedelta,timezone
import json
from pathlib import Path
from types import SimpleNamespace
import shutil
import numpy as np
import pandas as pd
import pytest
import auto_trader as at
from binance_client import BinanceClient
from market_data import closed_resample
from runtime_config import DEFAULT_CONFIG,configure_environment
from scanner import MarketScanner
from trading_engine import TradingEngine
from conftest import valid_signal


def synthetic_ohlcv(seed,now):
    rng=np.random.default_rng(seed);n=2400
    returns=rng.normal(.00018+(seed%6)*.00004,.003+(seed%4)*.001,n)
    returns[-1]=.0015
    close=100*np.exp(np.cumsum(returns));opened=np.r_[close[0]/np.exp(returns[0]),close[:-1]]
    volume=np.ones(n)*1e6;volume[-4:]=1.6e6
    return pd.DataFrame({'timestamp':pd.date_range(end=now-pd.Timedelta(minutes=5),periods=n,freq='5min'),
       'open':opened,'close':close,'high':np.maximum(opened,close)*1.0025,'low':np.minimum(opened,close)*.9975,'volume':volume})


@pytest.mark.parametrize('mode',['DEMO','REAL'])
@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_causal_engine_scanner_native_limit_stop_and_close(native_factory,mode,market,fixed_clock):
    trader,client,exchange,path=native_factory(mode,market)
    root=Path(__file__).resolve().parents[1]
    shutil.copytree(root/'Datos',path,dirs_exist_ok=True)
    cfg={**DEFAULT_CONFIG,'trading_mode':mode,'auto_trading':True,'leverage':3,'signal_analysis_mode':'TECHNICAL'}
    configure_environment(cfg);trader.apply_quality_config(cfg)
    engine=TradingEngine();engine.configure_from_config(cfg);trader._engine_ref=engine
    assert engine.neural.ready and not engine.neural.entry_eligible
    now=pd.Timestamp(datetime.now(timezone.utc)).floor('5min');candidate=None
    scanner=MarketScanner(futures_client=client if market=='FUTURES' else None,spot_client=client if market=='SPOT' else None,engine=engine)
    for seed in (16,*range(64)):
        data=synthetic_ohlcv(seed,now)
        exchange.feeds={'5m':data,'15m':closed_resample(data,'15m'),'1h':closed_resample(data,'1h')}
        exchange.price=float(data.close.iloc[-1])
        scanner=MarketScanner(futures_client=client if market=='FUTURES' else None,spot_client=client if market=='SPOT' else None,engine=engine)
        candidate=scanner._analyze_pair('BTCUSDT',market,client)
        if candidate is not None:
            gate_ok,_=trader._entry_profit_gate(candidate,exchange.price,3 if market=='FUTURES' else 1)
            if gate_ok and (market!='SPOT' or candidate.direction.value=='BUY'):break
            candidate=None
    assert candidate is not None,engine.diagnostics.snapshot()
    assert candidate.analysis_mode=='TECHNICAL' and candidate.model_id=='TECHNICAL_V1'
    assert candidate.neural_confidence==0 and candidate.mtf_validated and candidate.combined_score>=80
    assert scanner._analyze_pair('BTCUSDT',market,client) is None
    trade=trader.execute_signal(candidate)
    if trade is None:
        assert len(trader._pending_snipers)==1,trader.get_execution_status()
        pending=next(iter(trader._pending_snipers.values()))
        exchange.price=float(pending['sniper_limit_px'])
        exchange._fill(exchange.orders[int(pending['order_id'])])
        trader._monitor_pending_snipers()
        assert len(trader.open_trades)==1,trader.get_execution_status()
        trade=next(iter(trader.open_trades.values()))
    assert trade.usdt_amount<=10 and trade.quantity>0 and trade.protection_state=='NATIVE_VERIFIED'
    protected=trader._stop_controller.query(client,market,trade.symbol,trade.sl_order_id)
    assert trader._stop_controller.active_for(client,trade,protected,trade.exchange_stop_price,trader._remaining(trade))
    exchange.price=trade.take_profit+.1 if trade.side=='BUY' else trade.take_profit-.1
    trader.monitor_trades()
    assert not trader.open_trades,trader.get_execution_status()
    assert trade.qty_final_executed>0 and trade.execution_accounting_verified
    assert trader._cash_ledger.balance==pytest.approx(exchange.wallet-1000,abs=1e-8)
    trader.sync_account_balance()
    assert trader.get_account_info()['balance_source']=='BINANCE_'+mode
    assert any(c['path'].endswith('/klines') for c in exchange.calls)


def test_neural_unavailable_never_falls_back_to_technical(native_factory):
    trader,client,exchange,path=native_factory()
    cfg={**DEFAULT_CONFIG,'signal_analysis_mode':'NEURAL'};engine=TradingEngine();engine.configure_from_config(cfg)
    now=pd.Timestamp.now(tz='UTC').floor('5min');data=synthetic_ohlcv(16,now)
    assert not engine.ALLOW_TECHNICAL
    candidate=engine.analyze('BTCUSDT',data,'FUTURES',df_15m=closed_resample(data,'15m'),df_1h=closed_resample(data,'1h'))
    assert candidate is None
    assert any(r['code']=='NEURAL_UNAVAILABLE' for r in engine.diagnostics.snapshot()['recent_events'])


def test_all_stops_close_before_position_ai(native_factory,monkeypatch):
    trader,client,exchange,path=native_factory()
    first=trader.execute_signal(valid_signal(symbol='BTCUSDT'));second=trader.execute_signal(valid_signal(symbol='ETHUSDT'))
    assert first and second,trader.get_execution_status()
    submits=[];trader._position_ai_pool=SimpleNamespace(submit=lambda *args:submits.append(args))
    trader._position_ai_jobs={};trader._position_ai_last={}
    monkeypatch.setenv('CRYPTO_BOT_BACKGROUND_ENABLED','1')
    exchange.price=98.;trader.monitor_trades()
    assert not trader.open_trades and not submits
    assert first.qty_final_executed>0 and second.qty_final_executed>0


def test_pause_does_not_disable_timestop(native_factory):
    trader,client,exchange,path=native_factory()
    trade=trader.execute_signal(valid_signal());assert trade
    trade.opened_at=(datetime.now(timezone.utc)-timedelta(minutes=2)).isoformat()
    trader.timestop_enabled=True;trader.timestop_min=1;trader.enabled=False
    trader._daily_pause_until=datetime.now(timezone.utc).timestamp()+1200
    trader.monitor_trades()
    assert not trader.open_trades and trade.status=='CLOSED_TIMESTOP'


def test_real_namespace_migration_preserves_unverified_original(tmp_path,monkeypatch):
    monkeypatch.setattr(at,'_DATA_DIR',str(tmp_path))
    old_trades=tmp_path/'trades_binance.json';old_account=tmp_path/'account_balance.json'
    old_trades.write_text('[]');old_account.write_text(json.dumps({'account_balance':42.,'initial_deposit':42.}))
    monkeypatch.setattr(at,'TRADES_FILE',str(old_trades));monkeypatch.setattr(at,'ACCOUNT_FILE',str(old_account))
    client=BinanceClient(market_type='FUTURES',trading_mode='REAL')
    trader=at.AutoTrader(futures_client=client,trading_mode='REAL',enabled=False)
    assert Path(trader._trades_file).name=='trades_binance_real.json'
    assert old_trades.read_text()=='[]' and old_account.read_text()==json.dumps({'account_balance':42.,'initial_deposit':42.})
    assert trader._cash_ledger.balance==0 and trader.get_account_info()['account_balance'] is None
    assert trader._storage_error and not trader.enabled


@pytest.mark.parametrize('mode',['DEMO','REAL'])
def test_fresh_account_has_no_seed_capital(native_factory,mode):
    trader,client,exchange,path=native_factory(mode)
    assert trader.account_balance==0 and trader._cash_ledger.balance==0
    assert not trader.get_account_info()['exchange_verified']


def test_foreign_position_not_imported_or_closed_by_reconcile(native_factory):
    trader,client,exchange,path=native_factory('REAL')
    exchange.positions['BTCUSDT','BOTH']=(1.,100.)
    result=trader.reconcile_with_binance()
    assert result['imported']==0 and result['unmanaged'][0]['symbol']=='BTCUSDT'
    assert not trader.open_trades and not any(c['method']!='GET' for c in exchange.calls)
    assert trader.execute_signal(valid_signal()) is None
    assert not any(c['method']=='POST' and c['path'].endswith('/order') for c in exchange.calls)


def test_reconcile_does_not_duplicate_own_pending_limit(native_factory):
    trader,client,exchange,path=native_factory()
    data=valid_signal();data['execution_mode']='SNIPER';data['sniper_limit_price']=99.9
    assert trader.execute_signal(data) is None and len(trader._pending_snipers)==1
    trader.reconcile_with_binance()
    assert len(trader._pending_snipers)==1


def test_corrupted_open_position_fails_closed(native_factory):
    trader,client,exchange,path=native_factory()
    Path(trader._trades_file).write_text(json.dumps({'version':2,'backend':'EXCHANGE','open':[{'quantity':'broken'}],'history':[]}))
    trader._load_trades()
    assert trader._storage_error and not trader.enabled


def test_llm_status_has_no_remote_side_effect(monkeypatch):
    import strategy.llm_client as llm
    monkeypatch.setenv('OPENAI_API_KEY','fake-key-not-from-user')
    monkeypatch.setattr(llm,'_get_openai',lambda:(_ for _ in ()).throw(AssertionError('status must not init remote')))
    monkeypatch.setitem(llm._agent_status,'last_remote_success_ts',0)
    status=llm.get_agent_status()
    assert status['api_key_set'] and not status['active'] and not status['connection_verified']


def test_legacy_config_is_authenticated_and_migrated(tmp_path,monkeypatch):
    import config_security as security
    import hashlib,hmac,struct
    monkeypatch.setenv('SESSION_SECRET','test-legacy-secret-only')
    context=security._get_sec_ctx();key=context['key'];plain=json.dumps({'leverage':3,'auto_trading':False}).encode()
    encrypted=security._xor_decrypt(plain,key)
    raw=b'CBENC1'+struct.pack('>I',len(encrypted))+hmac.new(key[:32],encrypted,hashlib.sha256).digest()+encrypted
    path=tmp_path/'config.json';target=Path(str(path)+'.enc');target.write_bytes(raw)
    assert security.load_config_secure(str(path),{})['leverage']==3
    assert target.read_bytes().startswith(b'CBENC2')


def test_one_epoch_training_smoke_does_not_promote(tmp_path,monkeypatch):
    import train_neural as training
    monkeypatch.setenv('CRYPTO_BOT_DATA_DIR',str(tmp_path));monkeypatch.setenv('NEURAL_AUTO_PROMOTE','0');monkeypatch.setenv('TRAIN_RUN_CV','0')
    monkeypatch.setattr(training,'DATA_DIR',str(tmp_path));monkeypatch.setattr(training,'MODEL_PATH',str(tmp_path/'active_model.pth'))
    monkeypatch.setattr(training,'SCALER_PATH',str(tmp_path/'active_scaler.pkl'))
    data=synthetic_ohlcv(16,pd.Timestamp.now(tz='UTC').floor('5min'));monkeypatch.setattr(training,'download_30d',lambda *a,**k:data.copy())
    result=training.train(pairs=['BTCUSDT'],epochs=1,batch_size=64,use_adaptive=False)
    assert result['ok'] and result['feature_version']==2 and result['epochs']==1
    assert not result['promotion']['promoted'] and Path(result['model_path']).is_file()
    assert not Path(training.MODEL_PATH).exists()


def test_backtest_is_research_not_independent_oos(tmp_path,monkeypatch):
    import backtest,train_neural
    monkeypatch.setenv('CRYPTO_BOT_DATA_DIR',str(tmp_path));monkeypatch.setattr(backtest,'_DATA_DIR',str(tmp_path))
    monkeypatch.setattr(backtest,'RESULTS_PATH',str(tmp_path/'backtest_results.json'));monkeypatch.setattr(backtest,'REPORT_PATH',str(tmp_path/'backtest_report.md'))
    data=synthetic_ohlcv(16,pd.Timestamp.now(tz='UTC').floor('5min'));monkeypatch.setattr(train_neural,'download_30d',lambda *a,**k:data.copy())
    result=backtest.run_backtest(symbols=['BTCUSDT'],days=9,step_bars=96)
    assert result['ok'] and result['validation_type']=='RESEARCH_SIMULATION_NOT_INDEPENDENT_OOS'
    assert not (tmp_path/'trades_binance_demo.json').exists()


def test_independent_oos_manifest_rejects_nan_and_invalid_hash():
    from safe_model_io import independent_oos_valid
    evidence={'verified':True,'disjoint_from_training':True,'samples':2000,'dataset_sha256':'a'*64,'balanced_accuracy':.6,'macro_f1':.5}
    assert independent_oos_valid(evidence)
    assert not independent_oos_valid({**evidence,'balanced_accuracy':float('nan')})
    assert not independent_oos_valid({**evidence,'dataset_sha256':'not-a-hash'})
