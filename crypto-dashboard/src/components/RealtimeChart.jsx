import { useState, useEffect } from 'react';
import ReactApexChart from 'react-apexcharts';
import useRealtimeData from '../hooks/useRealtimeData';

const RealtimeChart = ({ symbol = 'BTCUSDT' }) => {
  // Đường dẫn cho 2 API
  const recentEndpoint = `http://localhost:8000/api/v1/klines/recent/${symbol}`;
  const realtimeEndpoint = `http://localhost:8000/api/v1/klines/realtime/${symbol}`;

  // State quản lý biểu đồ và trạng thái load nền
  const [series, setSeries] = useState([{ data: [] }]);
  const [isInitializing, setIsInitializing] = useState(true);

  // Hook lấy dữ liệu Real-time từ API 1 (vẫn chạy ngầm)
  const { data: realTimeData, error: realTimeError } = useRealtimeData(realtimeEndpoint);

  // BƯỚC 1: Lấy dữ liệu nền 24h qua từ API 2 (InfluxDB)
  useEffect(() => {
    const fetchRecentData = async () => {
      setIsInitializing(true);
      try {
        const response = await fetch(recentEndpoint);
        if (!response.ok) throw new Error("Không thể tải dữ liệu InfluxDB");
        const result = await response.json();
        
        // Map dữ liệu API 2 ({time, close_price}) sang định dạng ApexCharts {x, y}
        const initialData = result.data.map(item => ({
          x: new Date(item.time).getTime(),
          y: item.close_price
        }));
        
        setSeries([{ data: initialData }]);
      } catch (err) {
        console.error("Lỗi lấy dữ liệu nền InfluxDB:", err);
      } finally {
        setIsInitializing(false);
      }
    };

    fetchRecentData();
  }, [symbol]); // Chạy lại nếu người dùng đổi mã coin

  // BƯỚC 2: Nối dữ liệu Real-time (KeyDB) vào biểu đồ
  useEffect(() => {
    // Chỉ bắt đầu nối dữ liệu khi đã load xong biểu đồ nền từ InfluxDB
    if (!isInitializing && realTimeData && realTimeData.current_price) {
      const now = new Date().getTime();
      const newPoint = { x: now, y: realTimeData.current_price };

      setSeries(prevSeries => {
        const currentData = prevSeries[0].data;
        const updatedData = [...currentData, newPoint];
        
        // Vì InfluxDB trả về khá nhiều điểm (24h x 60 phút = 1440 điểm),
        // Ta có thể giữ giới hạn mảng ở mức 1500 điểm để chart vẫn cuộn mà không bị lag
        if (updatedData.length > 1500) {
          updatedData.shift(); 
        }
        return [{ data: updatedData }];
      });
    }
  }, [realTimeData, isInitializing]);

  // Hiển thị màn hình chờ trong lúc gọi API 2
  if (isInitializing) {
    return <div className="loading-state">Đang nạp dữ liệu nền từ InfluxDB...</div>;
  }
  
  if (realTimeError) {
    console.warn("Cảnh báo: Mất kết nối Real-time API 1", realTimeError);
  }

  // Cấu hình biểu đồ
  const options = {
    chart: { 
      type: 'line', 
      animations: { 
        enabled: true,
        easing: 'linear',
        dynamicAnimation: { speed: 2000 } 
      },
      toolbar: { show: true }, 
      zoom: { enabled: true } // Cho phép zoom vì dữ liệu dài 24h
    },
    colors: ['#00e676'],
    dataLabels: { enabled: false },
    stroke: { curve: 'smooth', width: 2 },
    title: { 
      text: `Live Chart ${symbol.toUpperCase()} - Giá: $${realTimeData?.current_price?.toLocaleString() || 'Đang cập nhật...'}`, 
      align: 'left' 
    },
    xaxis: { 
      type: 'datetime',
      labels: { datetimeUTC: false } 
    },
    yaxis: { 
      labels: { formatter: (val) => val.toFixed(2) },
      // Tự động scale trục Y để biểu đồ không bị bẹp
      forceNiceScale: true 
    },
    grid: { borderColor: '#333' },
    tooltip: { x: { format: 'dd MMM HH:mm:ss' } }
  };

  return (
    <div className="realtime-chart-container" style={{ padding: '20px' }}>
      <ReactApexChart 
        options={options} 
        series={series} 
        type="line" 
        height={450} 
      />
    </div>
  );
};

export default RealtimeChart;