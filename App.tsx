// App.js
// Crypto Monitor — Expo + React Native (single-file example)
// Features:
// - Dashboard with tracked cryptocurrencies shown as horizontally scrollable boxes
// - Fetch current prices from Binance REST + live updates via Binance combined WebSocket stream
// - Create price alerts (above / below target)
// - Persist tracked list and alerts with AsyncStorage
// - Local notifications via expo-notifications (works while app is foreground or background with limitations)
//
// How to use:
// 1. expo init crypto-monitor -y (choose blank managed workflow)
// 2. cd crypto-monitor
// 3. Replace App.js content with this file
// 4. expo install axios @react-native-async-storage/async-storage expo-notifications react-native-paper
// 5. expo start
// Note: Notifications require additional native setup for iOS/Android for background delivery. This example shows local notifications while app runs.

import React, { useEffect, useState, useRef } from 'react';
import { SafeAreaView } from 'react-native-safe-area-context';
import {
  View,
  TextInput,
  TouchableOpacity,
  FlatList,
  Dimensions,
  Alert,
  Keyboard,
} from 'react-native';
import axios from 'axios';
import AsyncStorage from '@react-native-async-storage/async-storage';
import * as Notifications from 'expo-notifications';
import * as Device from 'expo-device';
import { Provider as PaperProvider, Button, Text, Card, Dialog, Portal } from 'react-native-paper';

const BINANCE_REST = 'https://api.binance.com/api/v3/ticker/price';
const BINANCE_WS_BASE = 'wss://stream.binance.com:9443/btcusdt';

const STORAGE_KEYS = {
  TRACKED: '@tracked_cryptos',
  ALERTS: '@price_alerts',
};

// --- Types
type PricesRecord = Record<string, number>;


interface BinanceTicker {
symbol: string;
price: string; // Binance returns price as string
}


interface PriceAlert {
id: string;
symbol: string;
target: number;
direction: 'above' | 'below';
active: boolean;
}

// Helper: normalize symbol to binance format (e.g. BTC -> BTCUSDT)
function toBinanceSymbol(symbol: string) {
  symbol = symbol.trim().toUpperCase();
  if (symbol.endsWith('USDT') || symbol.endsWith('BUSD') || symbol.endsWith('BTC')) return symbol; // assume full
  return `${symbol}USDT`;
}

export default function App() {

  const [tracked, setTracked] = useState<string[]>(['BTCUSDT', 'ETHUSDT']);
  const [prices, setPrices] = useState<PricesRecord>({}); // { SYMBOL: price }
  const [newSymbol, setNewSymbol] = useState<string>('');
  const [alerts, setAlerts] = useState<PriceAlert[]>([]); // {id, symbol, target, direction: 'above'|'below', active}
  
  const wsRef = useRef<WebSocket | null>(null);
  const [isWsConnected, setIsWsConnected] = useState(false);
  const [showAlertDialog, setShowAlertDialog] = useState(false);
  const [alertDialogData, setAlertDialogData] = useState<{ symbol: string; target: string; direction: 'above' | 'below' }>({ symbol: '', target: '', direction: 'above' });

  // Register for notifications (for Expo client)
  useEffect(() => {
    registerForPushNotificationsAsync();
  }, []);

  // Load persisted data
  useEffect(() => {
    (async () => {
      try {
        const t = await AsyncStorage.getItem(STORAGE_KEYS.TRACKED);
        const a = await AsyncStorage.getItem(STORAGE_KEYS.ALERTS);
        if (t) setTracked(JSON.parse(t));
        if (a) setAlerts(JSON.parse(a));
      } catch (e) {
        console.warn('Failed to load storage', e);
      }
    })();
  }, []);

  // Persist tracked & alerts
  useEffect(() => { AsyncStorage.setItem(STORAGE_KEYS.TRACKED, JSON.stringify(tracked)); }, [tracked]);
  useEffect(() => { AsyncStorage.setItem(STORAGE_KEYS.ALERTS, JSON.stringify(alerts)); }, [alerts]);

  // Whenever tracked changes, (re)connect websocket to combined stream
  useEffect(() => {
    connectWebSocket();
    // Cleanup on unmount
    return () => {
      if (wsRef.current) {
        wsRef.current.close();
        wsRef.current = null;
      }
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [tracked.join(',')]);

  // Check alerts whenever price updates
  useEffect(() => {
    checkAlertsAgainstPrices();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [prices]);

  async function fetchInitialPrices(): Promise<void> {
    try {
      // Query Binance REST for the tracked symbols
      // Binance supports multiple symbol queries, but for simplicity we'll fetch all and filter
      const res = await axios.get<BinanceTicker[]>(BINANCE_REST);
      const data = res.data; // array of {symbol, price}
      
      const map: PricesRecord = {};
      const wanted = new Set(tracked.map(s => s.toUpperCase()));

      data.forEach((item) => {
        if (wanted.has(item.symbol)) 
          map[item.symbol] = parseFloat(item.price);
      });
      setPrices(prev => ({ ...prev, ...map }));
    } catch (e: any) {
      console.warn('Error fetching initial prices', e?.message ?? e);
    }
  }

  function connectWebSocket() {
    // Close any existing
    if (wsRef.current) {
      wsRef.current.close();
      wsRef.current = null;
    }

    if (!tracked || tracked.length === 0) {
      setIsWsConnected(false);
      return;
    }

    let url: string;
    if (tracked.length === 1) {
      url = `wss://stream.binance.com:9443/ws/${tracked[0].toLowerCase()}@trade`;
    } else {
      const streams = tracked.map(s => `${s.toLowerCase()}@trade`).join('/');
      url = `wss://stream.binance.com:9443/stream?streams=${streams}`;
    }

    try {
      const ws = new WebSocket(url);
      wsRef.current = ws;
      ws.onopen = () => {
        setIsWsConnected(true);
        fetchInitialPrices();
      };
      ws.onmessage = (e) => {
        try {
          const payload = JSON.parse(e.data);
          // Combined stream returns { stream, data }
          const d = payload.data || payload;
          if (d && d.s && d.p) {
            const symbol = d.s;
            const price = parseFloat(d.p);
            setPrices(prev => ({ ...prev, [symbol]: price }));
          }
        } catch (err) {
          console.warn('ws msg parse', err);
        }
      };
      ws.onerror = (err) => {
        console.warn('WS error', (err as any)?.message || err);
      };
      ws.onclose = () => {
        setIsWsConnected(false);
        // Try reconnect after short delay
        setTimeout(() => {
          connectWebSocket();
        }, 3000);
      };
    } catch (err) {
      console.warn('Failed to open WS', err);
    }
  }

  function addSymbol(raw: string) {
    const s = toBinanceSymbol(raw);
    if (!s) return;
    if (tracked.includes(s)) {
      Alert.alert('Já está na lista', `${s} já está sendo monitorada.`);
      return;
    }
    setTracked(prev => [...prev, s]);
    setNewSymbol('');
    Keyboard.dismiss();
  }

  function removeSymbol(symbol: string) {
    Alert.alert('Remover', `Remover ${symbol} do monitoramento?`, [
      { text: 'Cancelar', style: 'cancel' },
      { text: 'Remover', style: 'destructive', onPress: () => setTracked(prev => prev.filter(s => s !== symbol)) },
    ]);
  }

  function openAddAlertDialog(symbol: string) {
    setAlertDialogData({ symbol, target: '', direction: 'above' });
    setShowAlertDialog(true);
  }

  function saveAlert() {
    const id = `${alertDialogData.symbol}_${Date.now()}`;
    const parsed = parseFloat(alertDialogData.target);
    if (Number.isNaN(parsed)) { Alert.alert('Valor inválido'); return; }
    const newAlert = { id, symbol: alertDialogData.symbol, target: parsed, direction: alertDialogData.direction, active: true };
    setAlerts(prev => [...prev, newAlert]);
    setShowAlertDialog(false);
  }

  function removeAlert(id: string) {
    setAlerts(prev => prev.filter(a => a.id !== id));
  }

  async function triggerNotification(title: string, body: string) {
    try {
      await Notifications.scheduleNotificationAsync({ content: { title, body }, trigger: null });
    } catch (e) {
      console.warn('Notif error', e);
    }
  }

  function checkAlertsAgainstPrices() {
    if (!alerts || alerts.length === 0) return;
    const fired: Array<{ a: PriceAlert; price: number }> = [];
    const remaining = alerts.map(a => ({ ...a }));
    remaining.forEach((a) => {
      if (!a.active) return;
      const p = prices[a.symbol];
      if (typeof p !== 'number') return;
      if (a.direction === 'above' && p >= a.target) {
        fired.push({ a, price: p });
      }
      if (a.direction === 'below' && p <= a.target) {
        fired.push({ a, price: p });
      }
    });
    if (fired.length > 0) {
      fired.forEach(({ a, price }) => {
        triggerNotification(`Alerta: ${a.symbol}`, `${a.symbol} ${a.direction} ${a.target} — preço: ${price}`);
        // mark inactive
        setAlerts(prev => prev.map(x => x.id === a.id ? { ...x, active: false } : x));
      });
    }
  }

  // Render single crypto box
  function CryptoBox({ symbol, price }: { symbol: string; price?: number }) {
    const displayPrice = (price !== undefined) ? price.toFixed(4) : '—';
    return (
      <Card style={{ width: 340, marginVertical: 9 }}>
        <Card.Content style={{ alignItems: 'center' }}>
          <Text variant="titleMedium">{symbol}</Text>
          <Text variant="bodyLarge" style={{ fontSize: 20 }}>{displayPrice}</Text>
          <View style={{ flexDirection: 'row', justifyContent: 'space-between', marginTop: 8, width: '100%' }}>
            <Button onPress={() => openAddAlertDialog(symbol)}>Alerta</Button>
            <Button onPress={() => removeSymbol(symbol)}>Remover</Button>
          </View>
        </Card.Content>
      </Card>
    );
  }

  return (
    <PaperProvider>
      <SafeAreaView style={{ flex: 1, padding: 12 }}>
        <View style={{ flexDirection: 'row', justifyContent: 'space-between', alignItems: 'center' }}>
          <Text style={{ fontSize: 20, fontWeight: '700' }}>Crypto Monitor</Text>
          <View style={{ alignItems: 'flex-end' }}>
            <Text>WS: {isWsConnected ? 'connected' : 'disconnected'}</Text>
            <Text>Tracked: {tracked.length}</Text>
          </View>
        </View>

        {/* Add symbol input */}
        <View style={{ flexDirection: 'row', marginTop: 12 }}>
          <TextInput
            placeholder="ex: BTC or BTCUSDT"
            value={newSymbol}
            onChangeText={setNewSymbol}
            style={{ flex: 1, borderWidth: 1, borderColor: '#ddd', padding: 8, borderRadius: 6 }}
          />
          <TouchableOpacity onPress={() => addSymbol(newSymbol)} style={{ marginLeft: 8, justifyContent: 'center' }}>
            <View style={{ backgroundColor: '#2081C3', padding: 10, borderRadius: 6 }}>
              <Text style={{ color: '#fff' }}>Add</Text>
            </View>
          </TouchableOpacity>
        </View>

        {/* Dashboard: horizontally scrollable boxes */}
        <View style={{ marginTop: 16, flex: 1 }}>
          <FlatList
            data={tracked}
            keyExtractor={(item) => item}
            renderItem={({ item }) => <CryptoBox symbol={item} price={prices[item]} />}
            showsHorizontalScrollIndicator={false}
            contentContainerStyle={{
              paddingBottom: 80,
              alignItems: 'center',
            }}
          />
        </View>

        {/* Alerts list */}
        <View style={{ marginTop: 8 }}>
          <Text style={{ fontSize: 16, fontWeight: '600' }}>Alertas</Text>
          {alerts.length === 0 && <Text>Nenhum alerta configurado.</Text>}
          {alerts.map(a => (
            <View key={a.id} style={{ flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', paddingVertical: 6 }}>
              <Text>{a.symbol} — {a.direction} {a.target} {a.active ? '' : '(fired)'}</Text>
              <View style={{ flexDirection: 'row' }}>
                <Button compact onPress={() => setAlerts(prev => prev.map(x => x.id === a.id ? { ...x, active: !x.active } : x))}>{a.active ? 'Ativo' : 'Inativo'}</Button>
                <Button compact onPress={() => removeAlert(a.id)}>Remover</Button>
              </View>
            </View>
          ))}
        </View>

        {/* Alert creation dialog */}
        <Portal>
          <Dialog visible={showAlertDialog} onDismiss={() => setShowAlertDialog(false)}>
            <Dialog.Title>Criar alerta — {alertDialogData.symbol}</Dialog.Title>
            <Dialog.Content>
              <TextInput
                placeholder="Preço alvo"
                value={String(alertDialogData.target)}
                onChangeText={(t) => setAlertDialogData(prev => ({ ...prev, target: t }))}
                keyboardType="numeric"
                style={{ borderWidth: 1, borderColor: '#eee', padding: 8, marginBottom: 8 }}
              />
              <View style={{ flexDirection: 'row' }}>
                <TouchableOpacity onPress={() => setAlertDialogData(prev => ({ ...prev, direction: 'above' }))} style={{ marginRight: 8 }}>
                  <View style={{ padding: 8, borderWidth: 1, borderColor: alertDialogData.direction === 'above' ? '#2081C3' : '#ccc' }}>
                    <Text>Acima</Text>
                  </View>
                </TouchableOpacity>
                <TouchableOpacity onPress={() => setAlertDialogData(prev => ({ ...prev, direction: 'below' }))}>
                  <View style={{ padding: 8, borderWidth: 1, borderColor: alertDialogData.direction === 'below' ? '#2081C3' : '#ccc' }}>
                    <Text>Abaixo</Text>
                  </View>
                </TouchableOpacity>
              </View>
            </Dialog.Content>
            <Dialog.Actions>
              <Button onPress={() => setShowAlertDialog(false)}>Cancelar</Button>
              <Button onPress={saveAlert}>Salvar</Button>
            </Dialog.Actions>
          </Dialog>
        </Portal>

      </SafeAreaView>
    </PaperProvider>
  );
}

// Notification helper
async function registerForPushNotificationsAsync() {
  if (!Device.isDevice) {
    console.warn('Must use physical device for notifications');
    return;
  }
  const { status: existingStatus } = await Notifications.getPermissionsAsync();
  let finalStatus = existingStatus;
  if (existingStatus !== 'granted') {
    const { status } = await Notifications.requestPermissionsAsync();
    finalStatus = status;
  }
  if (finalStatus !== 'granted') {
    Alert.alert('Permissão negada', 'Não foi possível receber notificações.');
    return;
  }
}

