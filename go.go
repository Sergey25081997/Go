package main

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Конфигурация сервера
var (
	port           = 8080
	allowedExts    = []string{".pdf", ".jpeg"}
	maxFilesPerTask = 3    // максимум файлов на задачу
	maxActiveTasks  = 3    // максимум одновременно активных задач
)

// TaskStatus хранит статус одной задачи
type TaskStatus string

const (
	StatusPending  TaskStatus = "pending"  // задача создана, можно добавлять файлы
	StatusComplete TaskStatus = "complete" // задача готова, архив собран
	StatusFailed   TaskStatus = "failed"   // задача завершилась с ошибкой (не используется здесь)
)

// Task представляет задачу на создание архива
type Task struct {
	ID          string      `json:"id"`
	Files       []string    `json:"files"`        // ссылки, добавленные в задачу
	Status      TaskStatus  `json:"status"`       // статус задачи
	Errors      []string    `json:"errors"`       // ошибки скачивания файлов
	ArchiveURL  string      `json:"archive_url"`  // относительная ссылка на архив (после готовности)
	createdAt   time.Time   // для упрощения удаления устаревших - не используется в этом задании
	mutex       sync.Mutex  // для безопасной работы с задачей в горутинах
}

// В памяти храним все задачи
var (
	tasks      = make(map[string]*Task)
	tasksMutex sync.Mutex
	taskCount  = 0
)

// Проверка расширения файла (содержимое ссылки)
func isAllowedExtension(link string) bool {
	for _, ext := range allowedExts {
		if strings.HasSuffix(strings.ToLower(link), ext) {
			return true
		}
	}
	return false
}

// Создаём новую задачу
func createTaskHandler(w http.ResponseWriter, r *http.Request) {
	tasksMutex.Lock()
	defer tasksMutex.Unlock()

	// Проверяем, не превышен ли лимит активных задач
	activeCount := 0
	for _, t := range tasks {
		if t.Status == StatusPending {
			activeCount++
		}
	}
	if activeCount >= maxActiveTasks {
		http.Error(w, "Server busy: maximum active tasks reached", http.StatusTooManyRequests)
		return
	}

	// Генерация ID задачи (простой счетчик)
	taskID := strconv.Itoa(len(tasks) + 1)
	task := &Task{
		ID:        taskID,
		Status:    StatusPending,
		Files:     make([]string, 0),
		Errors:    make([]string, 0),
		createdAt: time.Now(),
	}
	tasks[taskID] = task

	resp := map[string]string{"task_id": taskID}
	writeJSON(w, resp, http.StatusCreated)
}

// Добавляем ссылку в задачу
func addFileHandler(w http.ResponseWriter, r *http.Request) {
	// В URL: /addfile?task_id=xxx

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "task_id is required", http.StatusBadRequest)
		return
	}

	var input struct {
		URL string `json:"url"`
	}
	err := json.NewDecoder(r.Body).Decode(&input)
	if err != nil || input.URL == "" {
		http.Error(w, "invalid json or missing url", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	// Проверка расширения
	if !isAllowedExtension(input.URL) {
		http.Error(w, "file type not allowed", http.StatusBadRequest)
		return
	}

	tasksMutex.Lock()
	task, ok := tasks[taskID]
	tasksMutex.Unlock()

	if !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}

	task.mutex.Lock()
	defer task.mutex.Unlock()

	if task.Status != StatusPending {
		http.Error(w, "cannot add file to completed task", http.StatusConflict)
		return
	}

	if len(task.Files) >= maxFilesPerTask {
		http.Error(w, "task already has max files", http.StatusBadRequest)
		return
	}

	// Добавляем ссылку в список файлов
	task.Files = append(task.Files, input.URL)

	// Если добавлено 3 файла — запускаем процесс скачивания и архивирования асинхронно
	if len(task.Files) == maxFilesPerTask {
		go processTask(task)
	}

	w.WriteHeader(http.StatusOK)
}

// Получаем статус задачи
func getStatusHandler(w http.ResponseWriter, r *http.Request) {
	// В URL: /status?task_id=xxx

	taskID := r.URL.Query().Get("task_id")
	if taskID == "" {
		http.Error(w, "task_id is required", http.StatusBadRequest)
		return
	}

	tasksMutex.Lock()
	task, ok := tasks[taskID]
	tasksMutex.Unlock()

	if !ok {
		http.Error(w, "task not found", http.StatusNotFound)
		return
	}

	task.mutex.Lock()
	defer task.mutex.Unlock()

	resp := map[string]interface{}{
		"status": task.Status,
		"errors": task.Errors,
	}
	if task.Status == StatusComplete {
		resp["archive_url"] = task.ArchiveURL
	}

	writeJSON(w, resp, http.StatusOK)
}

// Обработчик который скачивает файлы, создает архив и сохраняет его
func processTask(task *Task) {
	task.mutex.Lock()
	defer task.mutex.Unlock()

	var buf bytes.Buffer
	zipWriter := zip.NewWriter(&buf)
	task.Errors = nil // очищаем ошибки

	// скачиваем файлы и добавляем в архив
	for _, fileURL := range task.Files {
		err := addFileToZip(zipWriter, fileURL)
		if err != nil {
			task.Errors = append(task.Errors, fmt.Sprintf("Failed to download %s: %v", fileURL, err))
		}
	}
	zipWriter.Close()

	// создаём временный файл архива
	fileName := fmt.Sprintf("archive_%s.zip", task.ID)
	err := os.WriteFile(fileName, buf.Bytes(), 0644)
	if err != nil {
		task.Status = StatusFailed
		task.Errors = append(task.Errors, "Failed to save archive on server")
		return
	}

	task.Status = StatusComplete
	// архив доступен по относительному URL
	task.ArchiveURL = "/archives/" + fileName
}

// Скачиваем файл по URL и добавляем в zip архив
func addFileToZip(zipWriter *zip.Writer, fileURL string) error {
	// Проверяем валидность URL
	parsedURL, err := url.Parse(fileURL)
	if err != nil || !(parsedURL.Scheme == "http" || parsedURL.Scheme == "https") {
		return fmt.Errorf("invalid url")
	}

	client := http.Client{Timeout: 15 * time.Second}
	resp, err := client.Get(fileURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("http status %d", resp.StatusCode)
	}

	// Определяем имя файла по URL
	parts := strings.Split(parsedURL.Path, "/")
	fileName := parts[len(parts)-1]
	if fileName == "" {
		fileName = "file"
	}

	// Создаем файл внутри архива
	f, err := zipWriter.Create(fileName)
	if err != nil {
		return err
	}

	_, err = io.Copy(f, resp.Body)
	return err
}

// Помогает в записи JSON ответа
func writeJSON(w http.ResponseWriter, data interface{}, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func main() {
	// Папка для отдачи архивов
	http.Handle("/archives/", http.StripPrefix("/archives/", http.FileServer(http.Dir("."))))

	// Роуты API
	http.HandleFunc("/createtask", createTaskHandler)
	http.HandleFunc("/addfile", addFileHandler)
	http.HandleFunc("/status", getStatusHandler)

	fmt.Printf("Server started at :%d\n", port)
	err := http.ListenAndServe(fmt.Sprintf(":%d", port), nil)
	if err != nil {
		fmt.Println("Server failed to start:", err)
	}
}