import tkinter as tk
from tkinter import messagebox
from threading import Thread, Lock, Event
import time
from datetime import datetime
from collections import deque

class ProducerConsumerApp(tk.Tk):
    def __init__(self, buffer_size, delay, num_producers, num_consumers, time_quantum):
        super().__init__()
        self.title("Producer-Consumer Emulator with Round Robin Scheduling")
        self.geometry("1100x780")

        # Simulation params
        self.buffer_size = buffer_size
        self.delay = delay
        self.time_quantum = time_quantum
        self.running = True
        self.paused = False

        # Instance shared resources
        self.buffer = []
        self.buffer_lock = Lock()
        self.log_entries = []

        # GUI components
        self.canvas = tk.Canvas(self, width=980, height=180, bg="white")
        self.canvas.pack(pady=10)
        self.status = tk.Label(self, text="Simulation Running...", font=("Arial", 14, "bold"), fg="green")
        self.status.pack()

        btn_frame = tk.Frame(self)
        btn_frame.pack(pady=5)

        self.pause_btn = tk.Button(btn_frame, text="Pause", bg="orange", command=self.toggle_pause)
        self.pause_btn.grid(row=0, column=0, padx=5)

        self.stop_btn = tk.Button(btn_frame, text="Stop", bg="red", fg="white", command=self.stop_simulation)
        self.stop_btn.grid(row=0, column=1, padx=5)

        self.deadlock_btn = tk.Button(btn_frame, text="Check Deadlock", command=self.check_deadlock)
        self.deadlock_btn.grid(row=0, column=2, padx=5)

        self.save_btn = tk.Button(btn_frame, text="Export Log", command=self.export_log)
        self.save_btn.grid(row=0, column=3, padx=5)

        self.log_box = tk.Text(self, height=10, width=130)
        self.log_box.pack(pady=5)
        self.log("Simulation Started")

        state_frame = tk.Frame(self)
        state_frame.pack(pady=5)
        self.states_box = tk.Text(state_frame, height=8, width=130)
        self.states_box.pack()
        self.states_box.insert(tk.END, "Process States:\n")
        self.states_box.config(state='disabled')

        self.blocks = []
        self.visual_icons = {}
        self.draw_blocks()

        self.produce_count = []
        self.consume_count = []
        self.start_time = time.time()
        self.fig, self.ax = plt.subplots(figsize=(6, 2))
        self.canvas_fig = FigureCanvasTkAgg(self.fig, master=self)
        self.canvas_fig.get_tk_widget().pack()
        self.ani = animation.FuncAnimation(self.fig, self.update_graph, interval=1000)

        self.process_states = {}
        self.process_queue = deque()
        self.process_events = {}

        # Start producer threads
        for i in range(num_producers):
            pid = f"Producer-{i+1}"
            self.update_process_state(pid, "Ready")
            evt = Event()
            self.process_events[pid] = evt
            Thread(target=self.producer_thread, args=(i+1, pid, evt), daemon=True).start()
            self.process_queue.append(pid)

        # Start consumer threads
        for i in range(num_consumers):
            pid = f"Consumer-{i+1}"
            self.update_process_state(pid, "Ready")
            evt = Event()
            self.process_events[pid] = evt
            Thread(target=self.consumer_thread, args=(i+1, pid, evt), daemon=True).start()
            self.process_queue.append(pid)

        Thread(target=self.scheduler_thread, daemon=True).start()

    def draw_blocks(self):
        # draw visual buffer cells
        cell_width = max(80, (940 // max(1, self.buffer_size)))
        for i in range(self.buffer_size):
            x0 = 20 + i * cell_width
            y0 = 40
            rect = self.canvas.create_rectangle(x0, y0, x0 + 80, y0 + 60, fill="white")
            text = self.canvas.create_text(x0 + 40, y0 + 30, text="Empty")
            icon = self.canvas.create_text(x0 + 40, y0 - 10, text="", font=("Arial", 10))
            self.blocks.append((rect, text))
            self.visual_icons[i] = icon

    def update_view(self):
        for i in range(self.buffer_size):
            rect, text = self.blocks[i]
            if i < len(self.buffer):
                self.canvas.itemconfig(rect, fill="green")
                self.canvas.itemconfig(text, text=self.buffer[i])
            else:
                self.canvas.itemconfig(rect, fill="white")
                self.canvas.itemconfig(text, text="Empty")
            # Clear icons by default
            self.canvas.itemconfig(self.visual_icons[i], text="")

    def log(self, message):
        timestamp = datetime.now().strftime("%H:%M:%S")
        log_text = f"[{timestamp}] {message}\n"
        self.log_entries.append(log_text)
        self.log_box.insert(tk.END, log_text)
        self.log_box.see(tk.END)

    def update_process_state(self, pid, state):
        self.process_states[pid] = state
        self.states_box.config(state='normal')
        self.states_box.delete(1.0, tk.END)
        self.states_box.insert(tk.END, "Process States:\n")
        for k, v in self.process_states.items():
            self.states_box.insert(tk.END, f"{k}: {v}\n")
        self.states_box.config(state='disabled')

    def toggle_pause(self):
        self.paused = not self.paused
        state = "Paused" if self.paused else "Simulation Running..."
        color = "orange" if self.paused else "green"
        self.status.config(text=state, fg=color)
        self.pause_btn.config(text="Resume" if self.paused else "Pause")
        self.log(state)

    def producer_thread(self, producer_id, pid, evt):
        count = 1
        while self.running:
            evt.wait()
            if not self.running:
                break
            if self.paused:
                time.sleep(0.1)
                evt.clear()
                continue
            self.update_process_state(pid, "Executing")
            produced = False
            with self.buffer_lock:
                if len(self.buffer) < self.buffer_size:
                    item = f"P{producer_id}-I{count}"
                    self.buffer.append(item)
                    self.update_view()
                    # mark icon on last filled cell
                    idx = len(self.buffer) - 1
                    if idx in self.visual_icons:
                        self.canvas.itemconfig(self.visual_icons[idx], text="✨")
                    self.log(f"{pid} produced: {item}")
                    self.produce_count.append((time.time() - self.start_time, len(self.buffer)))
                    count += 1
                    produced = True
                else:
                    self.log(f"{pid} is waiting (Buffer Full)")
                    for i in range(self.buffer_size):
                        if i in self.visual_icons:
                            self.canvas.itemconfig(self.visual_icons[i], text="🔄")
                    self.update_process_state(pid, "Waiting")
            time.sleep(self.delay)
            evt.clear()
            if not produced:
                # small sleep to avoid busy loop if repeatedly scheduled
                time.sleep(0.05)
        self.update_process_state(pid, "Terminated")

    def consumer_thread(self, consumer_id, pid, evt):
        while self.running:
            evt.wait()
            if not self.running:
                break
            if self.paused:
                time.sleep(0.1)
                evt.clear()
                continue
            self.update_process_state(pid, "Executing")
            consumed = False
            with self.buffer_lock:
                if self.buffer:
                    item = self.buffer.pop(0)
                    self.update_view()
                    # mark icon on first cell (consumed)
                    if 0 in self.visual_icons:
                        self.canvas.itemconfig(self.visual_icons[0], text="💥")
                    self.log(f"{pid} consumed: {item}")
                    self.consume_count.append((time.time() - self.start_time, len(self.buffer)))
                    consumed = True
                else:
                    self.log(f"{pid} is waiting (Buffer Empty)")
                    for i in range(self.buffer_size):
                        if i in self.visual_icons:
                            self.canvas.itemconfig(self.visual_icons[i], text="🔄")
                    self.update_process_state(pid, "Waiting")
            time.sleep(self.delay)
            evt.clear()
            if not consumed:
                time.sleep(0.05)
        self.update_process_state(pid, "Terminated")

    def scheduler_thread(self):
        while self.running:
            if not self.paused and self.process_queue:
                pid = self.process_queue.popleft()
                if pid in self.process_events:
                    # set the event to allow the process to run
                    self.process_events[pid].set()
                    # let it run for the time quantum (preemptive)
                    time.sleep(self.time_quantum)
                    # clear event to preempt
                    self.process_events[pid].clear()
                    # append back to queue if still running
                    if pid in self.process_states and self.process_states.get(pid) != "Terminated":
                        self.process_queue.append(pid)
            else:
                time.sleep(0.1)

    def check_deadlock(self):
        # Deadlock considered if all processes are waiting
        if self.process_states and all(state == "Waiting" for state in self.process_states.values()):
            self.status.config(text="Deadlock Detected!", fg="red")
            self.log("Deadlock Detected!")
        else:
            self.status.config(text="No Deadlock.", fg="green")
            self.log("No Deadlock detected.")

    def stop_simulation(self):
        self.running = False
        self.status.config(text="Simulation Stopped.", fg="red")
        self.pause_btn.config(state='disabled')
        self.stop_btn.config(state='disabled')
        self.deadlock_btn.config(state='disabled')
        self.log("Simulation Stopped")
        for evt in self.process_events.values():
            evt.set()

    def export_log(self):
        with open("producer_consumer_log.txt", "w") as file:
            file.writelines(self.log_entries)
        self.log("Log exported to producer_consumer_log.txt")

    def update_graph(self, i):
        self.ax.clear()
        times_p = [x[0] for x in self.produce_count[-30:]]
        sizes_p = [x[1] for x in self.produce_count[-30:]]
        times_c = [x[0] for x in self.consume_count[-30:]]
        sizes_c = [x[1] for x in self.consume_count[-30:]]
        # We don't force colors here (matplotlib default)
        if times_p and sizes_p:
            self.ax.plot(times_p, sizes_p, label="After Produce")
        if times_c and sizes_c:
            self.ax.plot(times_c, sizes_c, label="After Consume")
        self.ax.set_title("Buffer Size Over Time")
        self.ax.set_xlabel("Time (s)")
        self.ax.set_ylabel("Buffer Size")
        self.ax.legend()
        self.ax.grid(True)

class ConfigWindow(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("Configure Simulation")
        self.geometry("350x350")
        self.entries = {}

        self.add_entry("Buffer Size", "6")
        self.add_entry("Delay (sec)", "1")
        self.add_entry("Producers", "2")
        self.add_entry("Consumers", "2")
        self.add_entry("Time Quantum (sec)", "2")

        tk.Button(self, text="Start Simulation", command=self.start_simulation).pack(pady=15)

    def add_entry(self, label, default):
        tk.Label(self, text=label).pack(pady=5)
        entry = tk.Entry(self)
        entry.insert(0, default)
        entry.pack()
        # store with the exact label key to avoid mismatch
        self.entries[label] = entry

    def start_simulation(self):
        try:
            buffer_size = int(self.entries["Buffer Size"].get())
            delay = float(self.entries["Delay (sec)"].get())
            producers = int(self.entries["Producers"].get())
            consumers = int(self.entries["Consumers"].get())
            time_quantum = float(self.entries["Time Quantum (sec)"].get())
            if buffer_size <= 0 or delay <= 0 or producers <= 0 or consumers <= 0 or time_quantum <= 0:
                raise ValueError
            self.destroy()
            app = ProducerConsumerApp(buffer_size, delay, producers, consumers, time_quantum)
            app.mainloop()
        except ValueError:
            messagebox.showerror("Invalid input", "Please input only positive numbers.")

if __name__ == "__main__":
    ConfigWindow().mainloop()
