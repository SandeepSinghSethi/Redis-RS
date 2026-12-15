#![allow(unused_imports)]
#![warn(unused_mut)]


use std::{any::{Any, TypeId, type_name}, clone, f32::consts::E, io::{Read, Write}, sync::Arc, time::{Duration, Instant}};
use tokio::{self, io::{AsyncReadExt, AsyncWriteExt}};
use resp::Value;
use anyhow::Result;

mod resp;

type AsyncSharedMap = Arc<tokio::sync::RwLock<std::collections::HashMap<String,Entry>>>;

// async fn fetch_from_db

#[derive(Debug,Clone)]
pub enum StoredValue {
    Str(String),
    List(Vec<String>),
}
#[derive(Debug,Clone)]
pub struct Entry {
    pub value : StoredValue,
    pub expiry_time : Option<std::time::Instant>,
}

impl Entry{
    pub fn is_expired(&self) -> bool {
        matches!(self.expiry_time, Some(t) if Instant::now() >= t)
    }
}


async fn handle_client(stream: tokio::net::TcpStream,db : AsyncSharedMap) {

    let mut handler = resp::RespHandler::new(stream);

    println!("Accepting new communication from the client");

    loop {
        let value = handler.read_value().await.unwrap();

        println!("Received value : {:?}",value);

        let response = if let Some(v) = value {
            let (command,args) = extract_command_str(v).unwrap(); // gets us updated array slicing off the command from the rest of the arguments for the requested command.
            match command.to_ascii_lowercase().as_str() {
                "ping" => Value::SimpleString("PONG".to_string()),
                "echo" => match args.first() {
                    Some(v) => v.clone(),
                    None => Value::SimpleString("ERR wrong number of arguments for 'echo' command".to_string())
                }
                "set" => cmd_set(&db,&args).await,
                "get" => cmd_get(&db,&args).await,
                "ttl" => cmd_ttl(&db,&args).await,
                "command" => Value::SimpleString("Command received".to_string()),
                "rpush" => rpush_cmd(&db,&args).await,
                "lrange" => rpush_list(&db,&args).await,
                "lpush" => lpush_cmd(&db,&args).await,
                "llen" => llen_cmd(&db,&args).await,
                "lpop" =>  lpop_cmd(&db,&args).await,
                c => Value::Error(format!("Unsupported command : {}",c))
            }
        } else {
            break;
        };
        println!("Sending response : {:?}",response);
        handler.write_value(response).await.unwrap();
    
    }   
}

async fn lpop_cmd(db : &AsyncSharedMap,args : &[Value]) -> Value {
    if args.len() < 1 {
        return Value::Error("Arguments required for the given command: lpop <array_name>".to_string());
    };
    

    let mut count: usize = 1; 
    if args.len() == 2 {
            count = match unpack_bulk_str(args[1].clone()) {
                Ok(v) => match v.parse::<usize>() {
                    Ok(c) => c,
                    Err(_) => return Value::Error("Invalid count value provided for lpop command".to_string())
                },
                Err(_) => return Value::Error("Invalid type of value given as an argument for count".to_string())
            };
    };

    let array_name = match unpack_bulk_str(args[0].clone()) {
        Ok(s) => s,
        Err(_) => return Value::Error("Invalid type of value given as an argument for array name".to_string())
    };

    let mut map = db.write().await;

    let Some(entry) = map.get_mut(&array_name) else {
        return Value::Null
    };
    match &mut entry.value {
        StoredValue::List(list) => {
            if list.is_empty() {
                return Value::Null
            }

            let tt_count = if count > list.len() {
                list.len()
            }else {
                count
            };

            let mut popped_item: Vec<Value> = Vec::with_capacity(tt_count);

            for i in 0..tt_count {
                popped_item.push(Value::BulkString(list.remove(0)));
            }
            Value::Array(popped_item)
        }
        StoredValue::Str(_) => {
            wrongtype()
        }
    }
}

async fn llen_cmd(db : &AsyncSharedMap, args : &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Error("Invalid number of Arguments provided to fetch length of the array ".to_string()    );
    }

    let array_name = match unpack_bulk_str(args[0].clone()) {
            Ok(s) => s,
            Err(_) => return Value::Error("No Such array exists with the given name".to_string())
    };

    let map = db.read().await;
    let Some(array) = map.get(&array_name) else {
        return Value::Integer(0)
    };

    match &array.value{
        StoredValue::List(list) => {
            Value::Integer(list.len() as i64)
        }
        StoredValue::Str(_) =>  {
            wrongtype()
        }
    }
}



async fn lpush_cmd(db : &AsyncSharedMap, args : &[Value]) -> Value {
    if args.len() < 2 {
        return Value::Error("Invalid number of arguments provided to add elements in the array ".to_string());
    }

    let array_name = match unpack_bulk_str(args[0].clone()) {
        Ok(s) => s,
        Err(_) => return Value::Error("ERR invalid key type for 'lpush' command".to_string())
    };

    let mut elems = Vec::with_capacity(args.len()-1);
    for i in 1..args.len() {
        match unpack_bulk_str(args[i].clone()) {
            Ok(s) => elems.push(s),
            Err(_) => return Value::Error("ERR invalid element type for 'lpush' command".to_string())
        }
    };

    // println!("Array name : {}, elements : {:?}",array_name,elems);
    elems.reverse();
    

    let mut map = db.write().await;
    let entry = map.entry(array_name).or_insert_with(|| Entry { value: StoredValue::List(Vec::new()), expiry_time: None });

    match &mut entry.value {
        StoredValue::List( list) => {
            list.splice(0..0,elems);
            println!("Updated list : {:?}",list);
            Value::Integer(list.len() as i64)
        }
        StoredValue::Str(_) => {
            Value::Error("WRONGTYPE ERROR : Operation against a key holding the wrong kind of value".to_string())
        }
    }
}

async fn rpush_list(db : &AsyncSharedMap, args : &[Value]) -> Value{
    if args.len() < 3 {
        return Value::Error("Invalid number of arguments provided to fetch elements in the array ".to_string())
    }
    
    let array_name = match unpack_bulk_str(args[0].clone()) {
        Ok(s) => s,
        Err(_) => return Value::SimpleString("ERR invalid key type for 'lrange' command".to_string())
    };

    let start = match unpack_bulk_str(args[1].clone()){
        Ok(start) => match start.parse::<i64>() {
            Ok(v) => v,
            Err(_) => return Value::Error("Error parsing start value for lrange cmd..".to_string()),
        },
        Err(_) => return Value::Error("Error parsing start value for lrange cmd..".to_string()),
    };

    let end = match unpack_bulk_str(args[2].clone()){
        Ok(end) => match end.parse::<i64>() {
            Ok(v) => v,
            Err(_) => return Value::Error("Error parsing end value for lrange cmd..".to_string()),
        },
        Err(_) => return Value::Error("Error parsing end value for lrange cmd..".to_string()),
    };

    let map = db.read().await;
    let array = if let Some(entry) = map.get(&array_name) {
        match &entry.value {
            StoredValue::List(list) => list,
            StoredValue::Str(_) => return Value::SimpleString("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()), // if a key exists in the hashmap but is not an array then this is returned.
        }
    } else {
        return Value::Array(Vec::new())
    };
    
    if end.is_positive() && (end > array.len() as i64) {
        return Value::SimpleString("Array indices can't be greater than array size".to_string());
    }

    // println!("Array : {:?}",array);

    let arr_size = array.len() as i64;
    
    let x = if start < 0 { (start+arr_size).max(0) } else { start };
    let y = if end < 0 { (end+arr_size).max(0) } else { end };

    // println!("{x} to {y}");
    if x > y || x > arr_size{
        return Value::Array(Vec::new())
    }
    let start = x;
    let stop = y.min(arr_size-1);
    // array[s ..= e] s to upto e including e, and array[s .. e] s and upto e (excluding e'th value)
    let items : Vec<Value> = array[start as usize ..= stop as usize]
        .iter()
        .map(|x| Value::BulkString(x.clone()))
        .collect();

    Value::Array(items)
}


async fn rpush_cmd(db : &AsyncSharedMap, args : &[Value]) -> Value {
    if args.len() < 2 {
        return Value::Error("Invalid number of arguments provided to add elements in the array ".to_string())
    }

    let array_name = match unpack_bulk_str(args[0].clone()) {
        Ok(v) => v,
        Err(_) => return Value::SimpleString("ERR invalid array name type for 'rpush' command".to_string())
    };

    let mut elems = Vec::with_capacity(args.len()-1);
    for i in 1..args.len() {
        match unpack_bulk_str(args[i].clone()) {
            Ok(v) => elems.push(v),
            Err(_) => return Value::SimpleString("ERR invalid element type for 'rpush' command".to_string())
        }
    }
    
    let mut map = db.write().await;
    // map.en
    // if array exists and check if it is expired then remove,
    if let Some(e) = map.get(&array_name) {
        if e.is_expired() {
            map.remove(&array_name);
        }
    }

    // if no expiration is there means none, so get the array or create if not exists.
    let entry = map.entry(array_name).or_insert_with(|| Entry {
        value : StoredValue::List(Vec::new()),
        expiry_time : None 
    });

    match &mut entry.value {
        StoredValue::List(list) => {
            list.extend(elems);
            return Value::Integer(list.len() as i64);
        }
        StoredValue::Str(_) => {
            return Value::SimpleString("WRONGTYPE ".to_string());
        }
    }

    Value::Null
}

async fn cmd_ttl(db : &AsyncSharedMap,args : &[Value]) -> Value {
    if args.len() != 1 {
        return Value::SimpleString("Expected a key to be fetched for".to_string())
    }

    let key = match unpack_bulk_str(args[0].clone()) {
        Ok(v) => v,
        Err(_) => return Value::SimpleString("ERR invalid key type for 'ttl' command".to_string())
    };

    let map = db.read().await;
    
    if let Some(entry) = map.get(&key) {
        match entry.expiry_time {
            None => return Value::SimpleString("-1".to_string()),
            Some(T) => {
                let now = Instant::now();
                if now < T {
                    let remaining_time = T.duration_since(now).as_secs() as u64;
                    return Value::SimpleString(remaining_time.to_string())
                }
                else{
                    return Value::SimpleString("-2".to_string())
                }
            }
        }
    }
    Value::Null 
}

async fn cmd_set(db: &AsyncSharedMap,args : &[Value]) -> Value {
    // so after set key and value are extracted as 0 and 1 , then write lock is acquired on the db and OK is returned as the response to the client.
    if args.len() < 2 {
        return Value::SimpleString("ERR wrong number of arguments for 'set' command".to_string());
    }

    let key = match unpack_bulk_str(args[0].clone()) {
        Ok(v) => v,
        Err(_) => return Value::SimpleString("ERR invalid key type for 'set' command".to_string())
    };

    let value = match unpack_bulk_str(args[1].clone()) {
        Ok(v) => v,
        Err(_) => return Value::SimpleString("ERR invalid value type for 'set' command".to_string()),
    };

    let mut expires_at : Option<Instant> = None;

    // SET a b [EX|PX] [VALUE] ..... ..... .....
    // so it comes with 2 sets of arguments, one is key and others' value, so we do i+=2;

    let mut i = 2;
    while i < args.len() {
        let option = match unpack_bulk_str(args[i].clone()) {
            Ok(v) => v.to_ascii_lowercase(),
            Err(_) => return Value::SimpleString("ERR invalid option type for 'set' sub-command".to_string()),
        };
        println!("Option : {}",option);

        match option.as_str() {
            "ex" | "px" => {
                if i+1 >= args.len() {
                    return Value::SimpleString("An argument is required for the ex|px subcommand".to_string());
                }
                let expire_time = match unpack_bulk_str(args[i+1].clone()) {
                    Ok(v) => v.parse::<u64>().unwrap_or(0),
                    Err(_) => return Value::SimpleString("ERR invalid expire time type for 'set'".to_string()),
                } ;
                if expire_time < 0 {
                    return Value::SimpleString("ERR invalid expire time value for 'set'".to_string());
                }
                // println!("Expire time : {:?} : {}",type_of(&expire_time), expire_time);
                
                let duration = if option == "ex" {
                    Duration::from_secs(expire_time)
                } else {
                    Duration::from_millis(expire_time)
                };
                expires_at = Some(Instant::now() + duration);
                // println!("Expires at: {:?} , {:?}", expires_at, duration);

                i += 2;
            },
            _ => return Value::SimpleString(format!("ERR unknown option for 'set' sub-command : {}",option))
        }
    }



    db.write().await.insert(key,Entry { value : StoredValue::Str(value), expiry_time: expires_at });
    Value::SimpleString("OK".to_string())
}

fn type_of<T>(_: &T) -> &'static str {
    std::any::type_name::<T>()
}

async fn cmd_get(db: &AsyncSharedMap,args : &[Value]) -> Value {
    // so after set key and value are extracted as 0 and 1 , then write lock is acquired on the db and OK is returned as the response to the client.
    if args.len() != 1 {
        return Value::SimpleString("ERR wrong number of arguments for 'get' command".to_string());
    }

    let key = match unpack_bulk_str(args[0].clone()) {
        Ok(v) => v,
        Err(_) => return Value::SimpleString("ERR invalid key type for 'get' command".to_string())
    };

    {
        let map = db.read().await;
        let Some(entry) = map.get(&key) else {
            return Value::Null;
        };

        match entry.expiry_time {
            Some(T) if Instant::now() >= T => {

            },
            _ => {
                return match &entry.value {
                    StoredValue::Str(s) => Value::BulkString(s.clone()),
                    StoredValue::List(_) => wrongtype() 
                }
            }
        }
    }


    let mut map = db.write().await;
    map.remove(&key);
    Value::Null
}

fn wrongtype() -> Value {
    Value::Error("WRONGTYPE Operation against a key holding the wrong kind of value".into())
}

fn extract_command_str(value: Value) -> anyhow::Result<(String,Vec<Value>)> {
    match value {
        Value::Array(a) => {
            Ok((
                unpack_bulk_str(a.first().unwrap().clone())?,
                a.into_iter().skip(1).collect()
            ))
        },
        _ => Err(anyhow::anyhow!("Expected an array of values"))
    }
}

fn unpack_bulk_str(value: Value) -> Result<String> {
    match value {
        Value::BulkString(s) => Ok(s),
        _ => Err(anyhow::anyhow!("Expected a bulk string"))
    }
}

#[tokio::main]
async fn main() {
    println!("Hello, world!");
    
    let listener = tokio::net::TcpListener::bind("127.0.0.1:6379").await.unwrap();


    let db : AsyncSharedMap = Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new()));

    loop {
        let stream = listener.accept().await;
        let db = db.clone();

        match stream {
            Ok((stream,_)) => {
                println!("Initated a connection from : {}",stream.peer_addr().unwrap());

                tokio::spawn(async move {
                    handle_client(stream, db).await;
                });
            }
            Err(e) => {
                println!("Error : {}",e);
            }
        }
    }
    
}
