using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Linq;

class Program
{
    static List<ClientInfo> clients = new List<ClientInfo>();
    static Dictionary<string, string> userStatuses = new Dictionary<string, string>();

    static void Main()
    {
        TcpListener listener = new TcpListener(IPAddress.Any, 5000);
        listener.Start();
        Console.WriteLine("Сервер запущен на порту 5000");

        while (true)
        {
            TcpClient tcpClient = listener.AcceptTcpClient();
            Thread thread = new Thread(() => HandleClient(tcpClient));
            thread.Start();
        }
    }

    class ClientInfo
    {
        public string Name;
        public TcpClient Client;
    }

    static void HandleClient(TcpClient tcpClient)
    {
        NetworkStream stream = tcpClient.GetStream();
        byte[] buffer = new byte[1024];

        // первое сообщение — ник
        int bytes = stream.Read(buffer, 0, buffer.Length);
        string userName = Encoding.UTF8.GetString(buffer, 0, bytes).Trim();

        var info = new ClientInfo { Name = userName, Client = tcpClient };
        lock (clients) clients.Add(info);

        lock (userStatuses)
        {
            userStatuses[userName] = "ONLINE";
        }

        Console.WriteLine($"{userName} подключился");
        BroadcastUsersList();

        try
        {
            while (true)
            {
                bytes = stream.Read(buffer, 0, buffer.Length);
                if (bytes == 0) break;

                string message = Encoding.UTF8.GetString(buffer, 0, bytes);

                if (message.StartsWith("STATUS:"))
                {
                    // формат STATUS:Имя|Статус
                    string[] parts = message.Substring(7).Split('|');
                    if (parts.Length == 2)
                    {
                        string name = parts[0];
                        string status = parts[1];
                        lock (userStatuses)
                        {
                            userStatuses[name] = status;
                        }
                        BroadcastUsersList();
                    }
                }
                else if (message.StartsWith("FILE:"))
                {
                    // формат: FILE:имя|тип|размер
                    string[] parts = message.Substring(5).Split('|');
                    if (parts.Length != 3) continue;

                    string fileName = parts[0];
                    string fileType = parts[1];
                    int fileSize = int.Parse(parts[2]);

                    // читаем байты файла
                    byte[] fileBytes = new byte[fileSize];
                    int read = 0;
                    while (read < fileSize)
                    {
                        read += stream.Read(fileBytes, read, fileSize - read);
                    }

                    // сохраняем на сервере (по желанию)
                    System.IO.File.WriteAllBytes("received_" + fileName, fileBytes);

                    // рассылаем другим клиентам
                    BroadcastFile(fileName, fileType, fileBytes, tcpClient);

                    Console.WriteLine($"{userName} отправил файл: {fileName}");
                }

                else
                {
                    // обычное сообщение
                    Broadcast($"{userName}: {message}", tcpClient);

                    // после отправки — вернуть статус ONLINE
                    lock (userStatuses)
                    {
                        userStatuses[userName] = "ONLINE";
                    }
                    BroadcastUsersList();
                }
            }
        }
        catch { }
        finally
        {
            lock (clients) clients.Remove(info);
            lock (userStatuses) userStatuses[userName] = "OFFLINE";

            tcpClient.Close();
            Console.WriteLine($"{userName} отключился");
            BroadcastUsersList();
        }
    }

    static void Broadcast(string message, TcpClient sender)
    {
        byte[] data = Encoding.UTF8.GetBytes(message);
        lock (clients)
        {
            foreach (var c in clients)
            {
                if (c.Client != sender)
                {
                    try
                    {
                        c.Client.GetStream().Write(data, 0, data.Length);
                    }
                    catch { }
                }
            }
        }
    }

    static void BroadcastFile(string fileName, string fileType, byte[] fileBytes, TcpClient sender)
    {
        lock (clients)
        {
            foreach (var c in clients)
            {
                if (c.Client != sender)
                {
                    ThreadPool.QueueUserWorkItem(_ =>
                    {
                        try
                        {
                            NetworkStream ns = c.Client.GetStream();

                            // Отправляем заголовок с \n
                            string header = $"FILE:{fileName}|{fileType}|{fileBytes.Length}\n";
                            byte[] headerBytes = Encoding.UTF8.GetBytes(header);
                            ns.Write(headerBytes, 0, headerBytes.Length);

                            // Отправляем сам файл
                            ns.Write(fileBytes, 0, fileBytes.Length);
                        }
                        catch { }
                    });
                }
            }
        }
    }

    static void BroadcastUsersList()
    {
        string list;
        lock (clients)
            lock (userStatuses)
            {
                list = "USERS:" + string.Join(",", clients.Select(c =>
                {
                    string status = userStatuses.ContainsKey(c.Name) ? userStatuses[c.Name] : "ONLINE";
                    return $"{c.Name}|{status}";
                }));
            }

        byte[] data = Encoding.UTF8.GetBytes(list);
        lock (clients)
        {
            foreach (var c in clients)
            {
                try
                {
                    c.Client.GetStream().Write(data, 0, data.Length);
                }
                catch { }
            }
        }
    }
}