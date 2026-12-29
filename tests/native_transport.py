"""Binance REST falso SOLO para tests; producción siempre usa requests y Binance.

Ejercita el cliente real: URL, versión, firma, parámetros, órdenes y consultas.
No es backend configurable ni se importa fuera de tests.
"""
from copy import deepcopy
from decimal import Decimal
import hashlib
import hmac
import time
from urllib.parse import urlparse, urlencode
import requests


class Response:
    def __init__(self,body,status=200):
        self.body=body;self.status_code=status;self.headers={};self.text=str(body)
    def json(self):return deepcopy(self.body)


class NativeTransport:
    def __init__(self,mode='DEMO',market='FUTURES',hedge=False):
        self.mode=mode;self.market=market;self.hedge=hedge
        self.feeds={}
        self.price=100.;self.wallet=1000.;self.base=0.;self.can_trade=True
        self.orders={};self.algos={};self.fills={};self.positions={};self.calls=[];self.ids=100
        self.fee_asset='USDT';self.fee_rate=.0005 if market=='FUTURES' else .001
        self.limit_fill=False;self.failures={};self.cancel_replace_fail=False;self.algo_finish_without_fill=False
    @property
    def host(self):
        return {('DEMO','FUTURES'):'demo-fapi.binance.com',('DEMO','SPOT'):'demo-api.binance.com',
                ('REAL','FUTURES'):'fapi.binance.com',('REAL','SPOT'):'api.binance.com'}[self.mode,self.market]
    def fail_once(self,method,endpoint,kind='timeout_after'):self.failures[method,endpoint]=kind
    def next_id(self):self.ids+=1;return self.ids
    def locked(self):
        return sum(float(o['origQty'])-float(o['executedQty']) for o in self.orders.values()
                   if o['side']=='SELL' and o['status'] in {'NEW','PARTIALLY_FILLED'}) if self.market=='SPOT' else 0.
    def _fill(self,order,quantity=None):
        qty=float(order['origQty']) if quantity is None else float(quantity)
        side=order['side'];price=self.price;fee=qty*price*self.fee_rate
        if self.market=='SPOT':
            if side=='BUY':self.base+=qty-(qty*self.fee_rate if self.fee_asset=='BTC' else 0);self.wallet-=qty*price+(fee if self.fee_asset=='USDT' else 0)
            else:self.base-=qty;self.wallet+=qty*price-(fee if self.fee_asset=='USDT' else 0)
        else:
            ps=order.get('positionSide','BOTH');key=(order['symbol'],ps);amount,entry=self.positions.get(key,(0.,price))
            closing=(amount>0 and side=='SELL') or (amount<0 and side=='BUY')
            if closing:
                pnl=(price-entry)*qty*(1 if amount>0 else -1);self.wallet+=pnl
            delta=qty if side=='BUY' else -qty
            new=float(Decimal(str(amount))+Decimal(str(delta)))
            self.positions[key]=(new,price if abs(amount)<1e-10 else entry);self.wallet-=fee
        order.update(status='FILLED' if quantity is None or qty>=float(order['origQty'])-1e-10 else 'PARTIALLY_FILLED',
                     executedQty=str(qty),avgPrice=str(price),cumQuote=str(qty*price),cummulativeQuoteQty=str(qty*price))
        fill={'symbol':order['symbol'],'orderId':order['orderId'],'id':self.next_id(),'qty':str(qty),'price':str(price),
              'commission':str(qty*self.fee_rate if self.fee_asset=='BTC' else fee),'commissionAsset':self.fee_asset,'time':int(time.time()*1000)}
        self.fills[order['orderId']]=[fill]
        if self.market=='SPOT':order['fills']=[fill]
    def _trigger(self):
        for algo in list(self.algos.values()):
            if algo['algoStatus']!='NEW':continue
            hit=self.price<=float(algo['triggerPrice']) if algo['side']=='SELL' else self.price>=float(algo['triggerPrice'])
            if hit:
                algo['algoStatus']='FINISHED'
                if self.algo_finish_without_fill:continue
                qty=abs(self.positions.get((algo['symbol'],algo.get('positionSide','BOTH')),(0,0))[0])
                if qty<=0:continue
                oid=self.next_id();order={'symbol':algo['symbol'],'orderId':oid,'clientOrderId':'trigger_'+str(oid),
                   'origQty':str(qty),'executedQty':'0','type':'MARKET','side':algo['side'],'positionSide':algo.get('positionSide','BOTH'),'status':'NEW'}
                self.orders[oid]=order;self._fill(order);algo.update(actualOrderId=oid,actualPrice=str(self.price))
        for order in list(self.orders.values()):
            if self.market=='SPOT' and order['type']=='STOP_LOSS' and order['status']=='NEW' and self.price<=float(order['stopPrice']):self._fill(order)
    def _find(self,rows,p,id_name,client_name):
        oid=p.get(id_name);cid=p.get(client_name)
        return next((x for x in rows.values() if str(x.get(id_name))==str(oid) or (cid and (x.get('clientOrderId')==cid or x.get('clientAlgoId')==cid))),None)
    def request(self,method,url,params=None,headers=None,**kwargs):
        p=dict(params or {});parsed=urlparse(url);endpoint=parsed.path.rsplit('/',1)[-1];method=method.upper()
        # Las URLs oficiales se comprueban sin hacer conexiones de red.
        assert parsed.scheme=='https' and parsed.hostname==self.host,(url,self.host)
        assert parsed.path.startswith('/api/v3/' if self.market=='SPOT' else '/fapi/v'),url
        if 'signature' in p:
            signature=p.pop('signature');expected=hmac.new(b'fixture-secret',urlencode(p).encode(),hashlib.sha256).hexdigest()
            assert signature==expected;assert (headers or {}).get('X-MBX-APIKEY')=='fixture-key'
            assert abs(int(p['timestamp'])-time.time()*1000)<60000
        elif endpoint not in {'time','ping','exchangeInfo','price','24hr','klines'}:raise AssertionError('Endpoint privado sin firma: '+url)
        self.calls.append({'method':method,'path':parsed.path,'params':deepcopy(p),'host':parsed.hostname})
        failure=self.failures.pop((method,endpoint),None)
        if failure=='reject':return Response({'code':-2010,'msg':'Fixture explicit rejection'},400)
        if failure=='timeout_before':raise requests.exceptions.Timeout('fixture BEFORE response')
        result=self._dispatch(method,endpoint,p)
        if failure=='timeout_after':raise requests.exceptions.Timeout('fixture AFTER exchange accepted')
        return result
    def _dispatch(self,method,endpoint,p):
        self._trigger()
        if endpoint=='time':return Response({'serverTime':int(time.time()*1000)})
        if endpoint=='ping':return Response({})
        if endpoint=='exchangeInfo':
            step='0.00001' if self.market=='SPOT' else '0.001'
            return Response({'symbols':[{'symbol':s,'baseAsset':s[:-4],'quoteAsset':'USDT','status':'TRADING','contractType':'PERPETUAL',
                'filters':[{'filterType':'LOT_SIZE','stepSize':step,'minQty':step,'maxQty':'100000'},
                           {'filterType':'MARKET_LOT_SIZE','stepSize':step,'minQty':step,'maxQty':'100000'},
                           {'filterType':'PRICE_FILTER','tickSize':'0.01','minPrice':'0.01','maxPrice':'10000000'},
                           {'filterType':'MIN_NOTIONAL','minNotional':'5','notional':'5'}]} for s in ('BTCUSDT','ETHUSDT','SOLUSDT')]})
        if endpoint=='klines':
            frame=self.feeds.get(p['interval'])
            if frame is None:return Response([])
            import pandas as pd
            minutes={'1m':1,'5m':5,'15m':15,'1h':60}[p['interval']]
            return Response([[int(pd.Timestamp(r.timestamp).timestamp()*1000),str(r.open),str(r.high),str(r.low),str(r.close),str(r.volume),
                              int((pd.Timestamp(r.timestamp)+pd.Timedelta(minutes=minutes)).timestamp()*1000)-1,'0',10,'0','0','0']
                             for r in frame.tail(int(p.get('limit',1000))).itertuples()])
        if endpoint=='price':return Response({'symbol':p.get('symbol','BTCUSDT'),'price':str(self.price)})
        if endpoint=='24hr':return Response([{'symbol':'BTCUSDT','lastPrice':str(self.price),'quoteVolume':'100000001','priceChangePercent':'1'}])
        if endpoint=='account':
            if self.market=='SPOT':return Response({'canTrade':self.can_trade,'balances':[{'asset':'USDT','free':str(self.wallet),'locked':'0'},
                           {'asset':'BTC','free':str(self.base-self.locked()),'locked':str(self.locked())}]})
            margin=sum(abs(q)*entry/3 for q,entry in self.positions.values())
            return Response({'canTrade':self.can_trade,'totalWalletBalance':str(self.wallet),'totalMarginBalance':str(self.wallet),
                             'availableBalance':str(self.wallet-margin),'assets':[{'asset':'USDT','availableBalance':str(self.wallet-margin)}]})
        if endpoint=='balance':return Response([{'asset':'USDT','balance':str(self.wallet),'availableBalance':str(self.wallet-sum(abs(q)*entry/3 for q,entry in self.positions.values()))}])
        if endpoint=='positionRisk':return Response([{'symbol':symbol,'positionSide':side,'positionAmt':str(q),'entryPrice':str(entry),'leverage':'3','unRealizedProfit':'0','isolatedMargin':'0'} for (symbol,side),(q,entry) in self.positions.items()])
        if endpoint=='dual':return Response({'dualSidePosition':self.hedge})
        if endpoint=='marginType':return Response({'code':200,'msg':'success'})
        if endpoint=='leverage':return Response({'leverage':int(p['leverage']),'symbol':p['symbol'],'maxNotionalValue':'100000'})
        if endpoint in {'userTrades','myTrades'}:return Response(self.fills.get(int(p.get('orderId',0)),[]))
        if endpoint in {'openOrders','openAlgoOrders'}:
            rows=self.algos if endpoint=='openAlgoOrders' else self.orders
            return Response([r for r in rows.values() if r.get('algoStatus',r.get('status'))=='NEW'])
        if endpoint=='algoOrder':
            if method=='POST':
                assert p['algoType']=='CONDITIONAL' and p['type'] in {'STOP_MARKET','TAKE_PROFIT_MARKET'}
                assert p.get('closePosition')=='true' and 'quantity' not in p and 'reduceOnly' not in p
                if self.hedge:assert p['positionSide'] in {'LONG','SHORT'}
                oid=self.next_id();r={**p,'algoId':oid,'clientAlgoId':p['clientAlgoId'],'algoStatus':'NEW',
                                     'positionSide':p.get('positionSide','BOTH'),'actualOrderId':0,'actualPrice':'0'};self.algos[oid]=r;return Response(r)
            q=dict(p)
            if method=='DELETE':
                assert 'algoid' in p or 'clientalgoid' in p
                q={'algoId':p.get('algoid'),'clientAlgoId':p.get('clientalgoid')}
            r=self._find(self.algos,q,'algoId','clientAlgoId')
            if not r:return Response({'code':-2013,'msg':'Order does not exist'},400)
            if method=='DELETE' and r['algoStatus']=='NEW':r['algoStatus']='CANCELED'
            return Response(r)
        if endpoint=='cancelReplace':
            assert method=='POST' and self.market=='SPOT' and p['cancelReplaceMode']=='STOP_ON_FAILURE'
            old=self.orders.get(int(p['cancelOrderId']))
            if not old or old['status']!='NEW':return Response({'code':-2022,'msg':'Order cancel-replace failed.','data':{'cancelResult':'FAILURE','newOrderResult':'NOT_ATTEMPTED'}},400)
            old['status']='CANCELED'
            if self.cancel_replace_fail:
                self.cancel_replace_fail=False
                return Response({'code':-2021,'msg':'Order cancel-replace partially failed.','data':{'cancelResult':'SUCCESS','newOrderResult':'FAILURE'}},409)
            placed=self._dispatch('POST','order',p)
            return Response({'cancelResult':'SUCCESS','newOrderResult':'SUCCESS','cancelResponse':old,'newOrderResponse':placed.body})
        if endpoint=='order':
            if method=='POST':
                qty=float(p.get('quantity',0));side=p['side'];typ=p['type']
                if self.market=='FUTURES':
                    assert typ in {'MARKET','LIMIT'},'Condicional enviado incorrectamente a /order'
                    if self.hedge:assert p.get('positionSide') in {'LONG','SHORT'} and 'reduceOnly' not in p
                    if p.get('reduceOnly')=='true':
                        amount=self.positions.get((p['symbol'],'BOTH'),(0,0))[0]
                        if amount==0 or (amount>0 and side!='SELL') or (amount<0 and side!='BUY') or qty>abs(amount)+1e-10:
                            return Response({'code':-2022,'msg':'ReduceOnly Order is rejected.'},400)
                if self.market=='SPOT' and side=='SELL' and qty>self.base-self.locked()+1e-10:return Response({'code':-2010,'msg':'Account has insufficient balance for requested action'},400)
                oid=self.next_id();r={**p,'symbol':p['symbol'],'orderId':oid,'clientOrderId':p['newClientOrderId'],'origQty':str(qty),
                     'executedQty':'0','status':'NEW','positionSide':p.get('positionSide','BOTH')};self.orders[oid]=r
                if typ=='MARKET' or (typ=='LIMIT' and self.limit_fill):self._fill(r)
                if self.market=='SPOT' and typ in {'MARKET','LIMIT'}:assert p.get('newOrderRespType')=='FULL'
                return Response(r)
            r=self._find(self.orders,p,'orderId','origClientOrderId')
            if not r:return Response({'code':-2013,'msg':'Order does not exist'},400)
            if method=='DELETE' and r['status'] in {'NEW','PARTIALLY_FILLED'}:r['status']='CANCELED'
            return Response(r)
        raise AssertionError('Endpoint no cubierto por fixture: '+method+' '+endpoint)
