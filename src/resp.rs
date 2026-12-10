
/*
Simple strings 	RESP2 	Simple 	+
Simple Errors 	RESP2 	Simple 	-
Integers 	RESP2 	Simple 	:
Bulk strings 	RESP2 	Bulk 	$
Null bulk strings 	RESP2 	Bulk 	$-1\r\n
Arrays 	RESP2 	Aggregate 	*
Nulls 	RESP3 	Simple 	_
Booleans 	RESP3 	Simple 	#
Doubles 	RESP3 	Simple 	,
Big numbers 	RESP3 	Simple 	(
Bulk errors 	RESP3 	Bulk 	!
Verbatim strings 	RESP3 	Bulk 	=
Maps 	RESP3 	Aggregate 	%
Attributes 	RESP3 	Aggregate 	|
Sets 	RESP3 	Aggregate 	~
Pushes 	RESP3 	Aggregate 	> */

use anyhow::{Ok, Result};
use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt,AsyncWriteExt};

#[derive(Debug,Clone)]
pub enum Value{
    SimpleString(String),
    BulkString(String),
    Array(Vec<Value>),
    Null,
    Integer(i64),
    Error(String),
}

impl Value {
    pub fn serialize(self) -> String {
        match self {
            Value::SimpleString(s) => format!("+{}\r\n",s),
            Value::BulkString(s) => format!("${}\r\n{}\r\n",s.len(),s),
            Value::Null => "$-1\r\n".to_string(),
            Value::Integer(i) => format!(":{}\r\n",i),
            Value::Error(e) => format!("-{}\r\n",e),
            Value::Array(s) => {
                let mut serialized = format!("*{}\r\n",s.len());
                for item in s {
                    serialized.push_str(&item.serialize());
                }
                serialized
            },
            _ => panic!("Unsupported value type for serialization"),
        }
    }
}

pub struct RespHandler{
    stream: tokio::net::TcpStream,
    buffer: bytes::BytesMut,
}

impl RespHandler{
    pub fn new(stream: tokio::net::TcpStream) -> Self {
        Self {
            stream,
            buffer: bytes::BytesMut::with_capacity(512),
        }
    }

    pub async fn read_value(&mut self) -> Result<Option<Value>> {
        let bytes_read = self.stream.read_buf(&mut self.buffer).await?;

        if bytes_read == 0 {
            return Ok(None)
        }

        let (v,_) = parse_message(self.buffer.split())?;
        // println!("Parsed value : {:?}",v);
        Ok(Some(v))
    }

    pub async fn write_value(&mut self,value: Value) -> Result<()> {
        self.stream.write(value.serialize().as_bytes()).await?;
        Ok(())
    }
}

fn parse_message(buffer: BytesMut) -> Result<(Value,usize)> {
    match buffer[0] as char {
        '+' => parse_simple_string(buffer),
        '$' => parse_bulk_string(buffer),
        '*' => parse_array(buffer),
        '-' => parse_error(buffer),
        ':' => parse_integer(buffer),
        _ => Err(anyhow::anyhow!("Invalid RESP message type: {:?}", buffer)), 
    }
}

fn parse_integer(buffer: BytesMut) -> Result<(Value,usize)> {
    if let Some((data,size)) = read_until_clrf(&buffer[1..]) {
        let string = parse_int(data)?;
        return Ok((Value::Integer(string),size+1));
    }
    Err(anyhow::anyhow!("Incomplete integer message : {:?}",buffer))
}

fn parse_error(buffer: BytesMut) -> Result<(Value,usize)> {
    if let Some((data,size)) = read_until_clrf(&buffer[1..]) {
        let string = String::from_utf8(data.to_vec()).unwrap();
        return Ok((Value::Error(string),size+1))
    }

    return Err(anyhow::anyhow!("Incomplete error message : {:?}",buffer));
}

fn read_until_clrf(buffer: &[u8]) -> Option<(&[u8],usize)> {
    for i in 1..buffer.len() {
        if buffer[i-1] == b'\r' && buffer[i] == b'\n' {
            return Some((&buffer[0..(i-1)],i+1))
        }
    }
    return None
}

fn parse_simple_string(buffer: BytesMut) -> Result<(Value,usize)>{
    if let Some((data,size)) = read_until_clrf(&buffer[1..]) {
        println!("Data : {:?} , Size : {}",data,size);
        let string = String::from_utf8(data.to_vec()).unwrap();
        return Ok((Value::SimpleString(string),size+1))
    }

    return Err(anyhow::anyhow!("Incomplete simple string message : {:?}",buffer));
}

fn parse_bulk_string(buffer: BytesMut) -> Result<(Value,usize)>{
    let (bulk_str_len,bytes_consumed) = if let Some((data,size)) = read_until_clrf(&buffer[1..]) {
        let len = parse_int(data)?;
        (len,size+1)
    }
    else {
        return Err(anyhow::anyhow!("Incomplete bulk string length message : {:?}",buffer));
    };

    let end_of_bulk_str = bytes_consumed + bulk_str_len as usize;
    let total_parsed = end_of_bulk_str + 2; // +2 for the trailing \r\n

    Ok((Value::BulkString(String::from_utf8(buffer[bytes_consumed..end_of_bulk_str].to_vec())?),total_parsed))
}

fn parse_int(buffer: &[u8]) -> Result<i64> {
    Ok(String::from_utf8(buffer.to_vec())?.parse::<i64>()?)
}

fn parse_array(buffer: BytesMut) -> Result<(Value,usize)>{
    let (array_len,mut bytes_consumed) = if let Some((data,size)) = read_until_clrf(&buffer[1..]) {
        let array_len = parse_int(data)?;

        (array_len as usize,size+1)
    }
    else {
        return Err(anyhow::anyhow!("Invalid array format : {:?}",buffer))
    };

    let mut items = vec![];

    for _ in 0..array_len {
        let (array_item,len) = parse_message(BytesMut::from(&buffer[bytes_consumed..]))?;

        items.push(array_item);
        bytes_consumed += len;
    }

    Ok((Value::Array(items),bytes_consumed))
}
