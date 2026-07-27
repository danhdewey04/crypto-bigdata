import { useState, useEffect } from 'react';
import ReactApexChart from 'react-apexcharts';

// Nhận symbol làm tham số động
const HistoricalChart = ({ symbol = 'BTCUSDT' }) => {
  const [series, setSeries] = useState([]);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    const fetchHistory = async () => {
      setIsLoading(true);
      try {
        // Sử dụng URL động gọi đến API 3
        const response = await fetch(`http://localhost:8000/api/v1/klines/history/${symbol}?limit=50`);
        if (!response.ok) throw new Error(`Lỗi hệ thống: HTTP ${response.status}`);
        
        const result = await response.json();
        
        // Map dữ liệu từ định dạng API 3 sang định dạng của ApexChart (OHLC)
        // Dữ liệu API 3: { start_time, open, high, low, close }
        const formattedData = result.data.map(item => ({
          x: new Date(item.start_time).getTime(),
          y: [item.open, item.high, item.low, item.close]
        }));

        setSeries([{ data: formattedData }]);
        setError(null);
      } catch (err) {
        setError(err.message);
      } finally {
        setIsLoading(false);
      }
    };

    fetchHistory();
  }, [symbol]); // Chạy lại UseEffect nếu biến symbol thay đổi

  if (isLoading) return <div className="loading-state">Đang truy vấn Datalake qua Trino...</div>;
  if (error) return <div className="error-state" style={{ color: '#ff4d4f' }}>Lỗi lấy dữ liệu lịch sử: {error}</div>;

  const options = {
    chart: { type: 'candlestick', animations: { enabled: false } },
    title: { text: `Biểu đồ Lịch sử ${symbol.toUpperCase()} (Batch Layer)`, align: 'left' },
    xaxis: { type: 'datetime' },
    yaxis: { tooltip: { enabled: true } }
  };

  return (
    <div className="historical-chart-container">
      <ReactApexChart 
        options={options} 
        series={series} 
        type="candlestick" 
        height={450} 
      />
    </div>
  );
};

export default HistoricalChart;