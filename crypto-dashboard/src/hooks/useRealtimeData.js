import { useState, useEffect } from 'react';

const useRealtimeData = (endpoint, intervalMs = 2000) => {
  // Quản lý 3 trạng thái cốt lõi của một quá trình gọi dữ liệu
  const [data, setData] = useState([]);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    const fetchData = async () => {
      try {
        const response = await fetch(endpoint);
        if (!response.ok) throw new Error(`Lỗi hệ thống: HTTP ${response.status}`);
        
        const result = await response.json();
        
        setData(result.data || result);
        setError(null); // Xóa lỗi nếu gọi thành công
      } catch (err) {
        setError(err.message);
      } finally {
        setIsLoading(false); // Hoàn thành việc tải dù thành công hay thất bại
      }
    };

    // Khởi chạy ngay lập tức và thiết lập vòng lặp
    fetchData();
    const intervalId = setInterval(fetchData, intervalMs);

    // Dọn dẹp memory leak
    return () => clearInterval(intervalId);
  }, [endpoint, intervalMs]); 

  return { data, isLoading, error };
};

export default useRealtimeData;