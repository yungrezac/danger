const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
// Увеличиваем лимит размера пакета для передачи файлов
const io = new Server(server, { maxHttpBufferSize: 1e8 }); // 100 MB

app.use(express.static(path.join(__dirname, 'public')));

// Состояние системы
const workers = new Map(); 
const jobs = new Map();    
const taskQueue = [];      

// Распределенная файловая система (DFS)
// Формат: { fileId: { name, type, size, chunks: { chunkIndex: workerId } } }
const fileRegistry = new Map(); 

// Функция распределения вычислительных задач
function assignTasks() {
    for (const [socketId, worker] of workers.entries()) {
        if (worker.status === 'idle' && taskQueue.length > 0) {
            const task = taskQueue.shift();
            worker.status = 'busy';
            worker.currentTask = task;
            worker.socket.emit('execute_vm_task', task);
        }
    }
}

io.on('connection', (socket) => {
    console.log(`[Подключение] Новое устройство: ${socket.id}`);

    // --- РЕГИСТРАЦИЯ УЗЛА ---
    socket.on('register_worker', () => {
        workers.set(socket.id, { socket: socket, status: 'idle', currentTask: null });
        io.emit('stats_update', { workerCount: workers.size });
        assignTasks();
    });

    // ==========================================
    // 1. ВИРТУАЛЬНАЯ МАШИНА (ВЫЧИСЛЕНИЯ)
    // ==========================================
    socket.on('submit_vm_job', (data) => {
        const jobId = `job_${Date.now()}`;
        const { code, dataset } = data; // Получаем произвольный код и массив данных
        
        const tasks = dataset.map((item, index) => ({
            jobId,
            taskId: `task_${index}`,
            code: code,   // Произвольный код от клиента
            data: item    // Кусочек данных для обработки
        }));

        jobs.set(jobId, {
            clientId: socket.id,
            totalTasks: tasks.length,
            completedTasks: 0,
            results: [],
            startTime: Date.now()
        });

        taskQueue.push(...tasks);
        socket.emit('vm_job_started', { jobId, totalTasks: tasks.length });
        assignTasks();
    });

    socket.on('vm_task_result', (data) => {
        const { jobId, taskId, result, error } = data;
        const worker = workers.get(socket.id);

        if (worker) {
            worker.status = 'idle';
            worker.currentTask = null;
        }

        const job = jobs.get(jobId);
        if (job) {
            job.completedTasks += 1;
            job.results.push({ taskId, result, error });

            io.to(job.clientId).emit('vm_job_progress', {
                progress: Math.floor((job.completedTasks / job.totalTasks) * 100)
            });

            if (job.completedTasks === job.totalTasks) {
                io.to(job.clientId).emit('vm_job_complete', {
                    jobId,
                    results: job.results,
                    time: ((Date.now() - job.startTime) / 1000).toFixed(2)
                });
                jobs.delete(jobId);
            }
        }
        assignTasks();
    });

    // ==========================================
    // 2. РАСПРЕДЕЛЕННЫЙ ДИСК (ХРАНИЛИЩЕ)
    // ==========================================
    socket.on('upload_chunk', (data) => {
        const { fileId, fileName, fileType, fileSize, chunkIndex, totalChunks, chunkData } = data;
        
        // Регистрируем файл, если это первый чанк
        if (!fileRegistry.has(fileId)) {
            fileRegistry.set(fileId, { name: fileName, type: fileType, size: fileSize, totalChunks, chunks: {} });
            console.log(`[DFS] Начата загрузка файла: ${fileName}`);
        }

        // Ищем случайного воркера для хранения куска файла
        const workerIds = Array.from(workers.keys());
        if (workerIds.length === 0) {
            return socket.emit('dfs_error', { message: 'Нет доступных устройств для хранения!' });
        }
        
        // В реальной системе здесь был бы алгоритм балансировки, мы берем случайного
        const targetWorkerId = workerIds[Math.floor(Math.random() * workerIds.length)];
        
        // Записываем, у кого хранится чанк
        fileRegistry.get(fileId).chunks[chunkIndex] = targetWorkerId;

        // Отправляем чанк на устройство для сохранения на его "Диск"
        io.to(targetWorkerId).emit('store_file_chunk', { fileId, chunkIndex, chunkData });
        
        // Сообщаем клиенту об успешном распределении чанка
        socket.emit('chunk_uploaded', { chunkIndex, totalChunks });

        if (Object.keys(fileRegistry.get(fileId).chunks).length === totalChunks) {
            socket.emit('file_upload_complete', { fileId, fileName });
            io.emit('dfs_update', Array.from(fileRegistry.entries()).map(([id, f]) => ({ id, name: f.name, size: f.size })));
        }
    });

    // Клиент запрашивает скачивание файла
    socket.on('request_file', (fileId) => {
        const file = fileRegistry.get(fileId);
        if (!file) return socket.emit('dfs_error', { message: 'Файл не найден в кластере' });

        socket.emit('file_download_start', { fileId, name: file.name, type: file.type, totalChunks: file.totalChunks });

        // Запрашиваем каждый чанк у устройства, на котором он лежит
        for (const [chunkIndex, workerId] of Object.entries(file.chunks)) {
            if (workers.has(workerId)) {
                io.to(workerId).emit('retrieve_file_chunk', { fileId, chunkIndex, clientId: socket.id });
            } else {
                // Если устройство отключилось - файл поврежден (в реальных системах делают репликацию x3)
                socket.emit('dfs_error', { message: `Устройство с частью файла (чанк ${chunkIndex}) отключено. Файл поврежден.` });
            }
        }
    });

    // Воркер присылает запрошенный чанк с диска, пересылаем его клиенту
    socket.on('return_file_chunk', (data) => {
        const { clientId, fileId, chunkIndex, chunkData } = data;
        io.to(clientId).emit('file_chunk_received', { fileId, chunkIndex, chunkData });
    });

    // --- ОТКЛЮЧЕНИЕ ---
    socket.on('disconnect', () => {
        if (workers.has(socket.id)) {
            const worker = workers.get(socket.id);
            if (worker.status === 'busy' && worker.currentTask) {
                taskQueue.unshift(worker.currentTask);
            }
            workers.delete(socket.id);
            io.emit('stats_update', { workerCount: workers.size });
            assignTasks();
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Кластер запущен на http://localhost:${PORT}`));
