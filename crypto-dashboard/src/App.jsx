import { useState } from 'react';
import HistoricalChart from './components/HistoricalChart';
import RealtimeChart from './components/RealtimeChart';

function App() {
  const [viewMode, setViewMode] = useState('batch');

  return (
    <div className="App">
      <header className="App-header">
        <h1>Crypto Data Lakehouse Dashboard</h1>
        
        {/* Khu vực tạo Nút bấm chuyển đổi chế độ */}
        <div className="toggle-container" style={{ margin: '20px 0' }}>
          <button 
            onClick={() => setViewMode('batch')}
            style={{
              padding: '10px 20px',
              marginRight: '10px',
              backgroundColor: viewMode === 'batch' ? '#007bff' : '#444',
              color: 'white',
              border: 'none',
              cursor: 'pointer'
            }}
          >
            Chế độ Batch (Lịch sử)
          </button>
          
          <button 
            onClick={() => setViewMode('stream')}
            style={{
              padding: '10px 20px',
              backgroundColor: viewMode === 'stream' ? '#28a745' : '#444',
              color: 'white',
              border: 'none',
              cursor: 'pointer'
            }}
          >
            Chế độ Stream (Real-time)
          </button>
        </div>
      </header>
      
      <main>
        {/* 
          Kỹ thuật Conditional Rendering sử dụng toán tử ba ngôi (? :):
          Nếu viewMode đang là 'batch' thì render <HistoricalChart />
          Nếu không phải thì render <RealtimeChart /> 
        */
        }
        {viewMode === 'batch' ? <HistoricalChart symbol="BTCUSDT" /> : <RealtimeChart symbol="BTCUSDT" />}
      </main>
    </div>
  );
}

export default App;